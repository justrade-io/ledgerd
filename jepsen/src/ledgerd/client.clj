(ns ledgerd.client
  "Jepsen client for LEDGERD, driving the real write-client over Java interop.

  Each Jepsen worker owns its own WriteClient with a unique clientId, so the
  per-client dedup keys (clientId, clientSeq) never collide across workers. The
  client runs in raw single-shot mode: a command is sent exactly once and an
  unacknowledged command surfaces as an indeterminate (:info) result rather than
  being masked by an idempotent retry, which is what a linearizability-style
  checker needs to observe."
  (:require [clojure.string :as str]
            [jepsen.client :as client])
  (:import (io.justrade.ledgerd.write.client WriteClient ResultHandler)
           (io.justrade.ledgerd.write.client.config ClientConfig)
           (io.justrade.ledgerd.protocol CommandType StatusCode)
           (java.util.concurrent TimeUnit)))

;; The single account whose balance is the counter under test for J1.
(def ^:private account 100)

;; Assigns a unique clientId to each opened worker client.
(def ^:private client-id-seq (atom 0))

(defn- ingress-endpoints
  "Builds the Aeron cluster ingress endpoint list id=host:port from the test's
  node order, matching ClusterConfig's PORT_BASE 20100 and PORT_STRIDE 100."
  [test]
  (->> (:nodes test)
       (map-indexed (fn [i node] (str i "=" node ":" (+ 20100 (* i 100)))))
       (str/join ",")))

(defn- make-handler [results expired]
  (reify ResultHandler
    (onResult [_ _id-hi id-lo status balance has-balance _allowance _has-allowance]
      (swap! results assoc id-lo {:status status
                                  :balance (when has-balance balance)}))
    (onExpired [_ _id-hi id-lo]
      (swap! expired conj id-lo))))

(defn- await-result
  "Drives the client's poll loop until the command resolves (result or expiry)
  or the deadline passes, returning :ok / :fail / :info enriched op data. base is
  the op's value map (:amount plus any account fields); on success it is enriched
  with the post-apply :balance so the checker sees a uniform value shape across
  credit, transfer, and probe ops."
  [^WriteClient wc results expired id-lo base op timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (.poll wc)
      (cond
        (contains? @results id-lo)
        (let [{:keys [status balance]} (get @results id-lo)]
          (if (= StatusCode/SUCCESS status)
            (assoc op :type :ok :value (assoc base :balance balance))
            (assoc op :type :fail :value base :error (str status))))

        (contains? @expired id-lo)
        (assoc op :type :info :value base :error :timeout)

        (< (System/currentTimeMillis) deadline)
        (recur)

        :else
        (assoc op :type :info :value base :error :timeout)))))

(defrecord LedgerdClient [^WriteClient wc results expired op-timeout-ms]
  client/Client
  (open! [this test _node]
    (let [results (atom {})
          expired (atom #{})
          client-id (swap! client-id-seq inc)
          ;; When the control host is not co-located with the cluster (the AWS
          ;; topology), the egress channel must advertise a routable address the
          ;; nodes can send results back to, not the default localhost. Mirrors
          ;; the LEDGERD_EGRESS_ENDPOINT knob used by the example load drivers.
          egress-host (System/getenv "LEDGERD_EGRESS_ENDPOINT")
          ;; The credit workload needs raw single-shot so an unacknowledged
          ;; command surfaces as indeterminate for its bounded checker. The
          ;; transfer workload instead asserts exact conservation on a final
          ;; snapshot, which holds under exactly-once regardless of retries, so
          ;; it uses retrying mode (maxRetries > 0): the client resends the same
          ;; dedup-protected command id until acknowledged, making fund,
          ;; transfer, and probe reliably apply once and ride through tail
          ;; latency instead of leaving holes in the snapshot.
          raw? (not= "transfer" (:workload test "credit"))
          b (ClientConfig/builder client-id (ingress-endpoints test))
          _ (when-not (str/blank? egress-host)
              (.egressChannel b (str "aeron:udp?endpoint=" egress-host ":0")))
          _ (if raw?
              (doto b
                (.rawSingleShot true)
                (.messageTimeoutNs (.toNanos TimeUnit/SECONDS 5)))
              (doto b
                (.rawSingleShot false)
                (.maxRetries 64)
                (.messageTimeoutNs (.toNanos TimeUnit/SECONDS 30))))
          config (.build b)
          wc (WriteClient. config (make-handler results expired))]
      (assoc this :wc wc :results results :expired expired)))

  (setup! [_this _test])

  (invoke! [_this _test op]
    (case (:f op)
      ;; Single-account credit counter (J1-J4 credit workload). Input :value is
      ;; the credit amount.
      :credit
      (let [amount (long (:value op))
            id-lo (.submit wc CommandType/CREDIT
                           (long account) (long 0) (long 0) amount)]
        (await-result wc results expired id-lo {:amount amount} op op-timeout-ms))

      ;; Transfer workload: seed a named account so it exists before transfers.
      :fund
      (let [{:keys [account amount]} (:value op)
            id-lo (.submit wc CommandType/CREDIT
                           (long account) (long 0) (long 0) (long amount))]
        (await-result wc results expired id-lo
                      {:account account :amount amount} op op-timeout-ms))

      ;; Transfer workload: atomically move amount from one account to another.
      :transfer
      (let [{:keys [from to amount]} (:value op)
            id-lo (.submit wc CommandType/TRANSFER
                           (long from) (long to) (long 0) (long amount))]
        (await-result wc results expired id-lo
                      {:from from :to to :amount amount} op op-timeout-ms))

      ;; A CREDIT of 0 is a committed no-op whose ack returns the account's
      ;; post-apply balance: a linearizable balance read through the consensus
      ;; log, needing no separate read path. :probe ops form the final snapshot;
      ;; :warmup ops are identical reads issued during the settle phase to keep
      ;; the client polling (so retrying transfers drain and the Aeron session
      ;; stays warm) and are ignored by the conservation checker.
      (:probe :warmup)
      (let [acct  (:account (:value op))
            id-lo (.submit wc CommandType/CREDIT
                           (long acct) (long 0) (long 0) (long 0))]
        (await-result wc results expired id-lo {:account acct} op op-timeout-ms))))

  (teardown! [_this _test])

  (close! [_this _test]
    (when wc
      (.close wc))))

(defn client []
  (map->LedgerdClient {:op-timeout-ms 20000}))
