(ns ledgerd.core
  "Jepsen test entry point for LEDGERD.

  Two workloads share one harness. The credit workload (J1-J4) has workers credit
  a single account and a bounded conservation checker confirm exactly-once value
  conservation. The transfer workload funds many accounts, moves value between
  them, and a strict conservation checker confirms the engine-wide total is
  unchanged by reading a final quiescent balance snapshot. A nemesis may inject
  faults under either: none, partition, kill, pause, clock, corrupt, or all."
  (:gen-class)
  (:require [jepsen [checker :as checker]
                    [cli :as cli]
                    [generator :as gen]
                    [tests :as tests]]
            [jepsen.os.debian :as debian]
            [ledgerd.checker :as lc]
            [ledgerd.client :as client]
            [ledgerd.db :as db]
            [ledgerd.nemesis :as nem]))

;; Account id range for the transfer workload, kept clear of the credit
;; workload's single account (100) so the two never collide on a reused cluster.
(def ^:private account-base 1000)

(defn- credit-op [_test _ctx]
  {:f :credit :value (inc (rand-int 100))})

(defn- transfer-op
  "A random transfer between two distinct accounts, amount in [1, max-transfer].
  An amount an account cannot cover is rejected by the engine (a :fail), which
  still conserves the total, so no funds floor is enforced here."
  [accounts max-transfer]
  (let [v (vec accounts)
        n (count v)]
    (fn [_test _ctx]
      (let [i (rand-int n)
            j (mod (+ i 1 (rand-int (dec n))) n)]
        {:f :transfer
         :value {:from (nth v i) :to (nth v j) :amount (inc (rand-int max-transfer))}}))))

(defn- fund-gen
  "One CREDIT of seed per account, under no nemesis, so every account exists and
  the engine-wide total is exactly (* (count accounts) seed) before transfers."
  [accounts seed]
  (map (fn [a] {:f :fund :value {:account a :amount seed}}) accounts))

(defn- probe-gen
  "One balance probe per account for the final quiescent conservation snapshot."
  [accounts]
  (map (fn [a] {:f :probe :value {:account a}}) accounts))

(defn- warmup-op
  "A balance read of a random account, tagged :warmup so the checker ignores it.
  Streamed during the settle phase to keep the clients polling - which drains
  retrying transfers and keeps the Aeron sessions warm - without polluting the
  snapshot."
  [accounts]
  (let [v (vec accounts)
        n (count v)]
    (fn [_test _ctx]
      {:f :warmup :value {:account (nth v (rand-int n))}})))

(defn- credit-generator [opts pkg]
  (gen/phases
    ;; Interleave client credits with nemesis fault ops for the run duration.
    (gen/time-limit
      (:time-limit opts 600)
      (gen/nemesis
        (:generator pkg)
        (gen/stagger 1/50 credit-op)))
    ;; Heal any outstanding fault so the cluster settles and a final credit can
    ;; observe the converged balance.
    (gen/nemesis (:final-generator pkg))
    (gen/clients (gen/once credit-op))))

(defn- transfer-generator [opts pkg]
  (let [accounts     (range account-base (+ account-base (:accounts opts)))
        seed         (:seed opts)
        max-transfer (:max-transfer opts)]
    (gen/phases
      ;; Fund every account (no nemesis), then move value between them under
      ;; faults, heal, actively settle, and snapshot all balances.
      (gen/clients (fund-gen accounts seed))
      (gen/time-limit
        (:time-limit opts 600)
        (gen/nemesis
          (:generator pkg)
          (gen/stagger 1/50 (transfer-op accounts max-transfer))))
      (gen/nemesis (:final-generator pkg))
      ;; Active settle: stream reads so the clients keep polling, which drains
      ;; retrying transfers and keeps the Aeron sessions warm. An idle gen/sleep
      ;; would do neither - it would leave transfers mid-retry and stale the
      ;; session so the first snapshot probe times out.
      (gen/clients
        (gen/time-limit (:settle opts)
                        (gen/stagger 1/20 (warmup-op accounts))))
      ;; Snapshot sweep run twice over the drained, stable state: any straggling
      ;; probe is covered by a warm retry, and the checker's last-write-wins per
      ;; account is a consistent cut.
      (gen/clients (probe-gen accounts))
      (gen/clients (probe-gen accounts)))))

(defn ledgerd-test
  "Builds the Jepsen test map from parsed CLI options."
  [opts]
  (let [db        (db/db)
        pkg       (nem/package (assoc opts :db db))
        workload  (:workload opts "credit")
        transfer? (= workload "transfer")]
    (merge tests/noop-test
           opts
           {:name      (str "ledgerd-" workload "-" (:nemesis opts "none"))
            :os        debian/os
            :db        db
            :client    (client/client)
            :nemesis   (:nemesis pkg)
            :checker   (checker/compose
                         {:conservation (if transfer?
                                          (lc/transfer-conservation-checker
                                            (:accounts opts) (:seed opts))
                                          (lc/conservation-checker))
                          :stats        (checker/stats)
                          :perf         (checker/perf)})
            :generator (if transfer?
                         (transfer-generator opts pkg)
                         (credit-generator opts pkg))})))

(def cli-opts
  "Extra CLI options for the LEDGERD test."
  [[nil "--nemesis NAME" "Fault package: none, partition, kill, pause, clock, corrupt, or all."
    :default "none"]
   [nil "--nemesis-interval SECONDS" "Seconds between nemesis fault operations."
    :default 15
    :parse-fn #(Long/parseLong %)]
   [nil "--workload NAME" "Workload: credit (single-account counter) or transfer (multi-account conservation)."
    :default "credit"
    :validate [#{"credit" "transfer"} "must be 'credit' or 'transfer'"]]
   [nil "--accounts N" "transfer workload: number of accounts funded and probed."
    :default 100
    :parse-fn #(Long/parseLong %)
    :validate [pos? "must be positive"]]
   [nil "--seed AMOUNT" "transfer workload: amount credited to each account at funding."
    :default 1000
    :parse-fn #(Long/parseLong %)
    :validate [pos? "must be positive"]]
   [nil "--max-transfer AMOUNT" "transfer workload: maximum amount moved per transfer."
    :default 100
    :parse-fn #(Long/parseLong %)
    :validate [pos? "must be positive"]]
   [nil "--settle SECONDS" "transfer workload: settle time after healing before the probe sweep."
    :default 20
    :parse-fn #(Long/parseLong %)]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn  ledgerd-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
