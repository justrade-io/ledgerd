(ns ledgerd.client
  "Jepsen client for LEDGERD, driving the real write-client over Java interop.

  Each Jepsen worker owns its own WriteClient with a unique clientId, so the
  per-client dedup keys (clientId, clientSeq) never collide across workers. The
  client mode depends on the workload: the credit workload uses raw single-shot
  (an unacknowledged command stays indeterminate for its bounded checker); the
  transfer workload uses retrying mode (dedup makes each command apply exactly
  once) and reconnects a dead session for its final balance snapshot."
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

(defn- build-conn
  "Builds a fresh WriteClient and its result accumulators for a worker. The
  credit workload uses raw single-shot (an unacknowledged command stays
  indeterminate for its bounded checker); the transfer workload uses retrying
  mode (maxRetries > 0) so dedup-protected commands apply exactly once and ride
  through tail latency. Returns the connection map held in the client's atom."
  [test client-id]
  (let [results (atom {})
        expired (atom #{})
        ;; When the control host is off-cluster (the AWS topology), advertise a
        ;; routable egress endpoint the nodes can send results back to.
        egress-host (System/getenv "LEDGERD_EGRESS_ENDPOINT")
        raw? (not= "transfer" (:workload test "credit"))
        b (ClientConfig/builder client-id (ingress-endpoints test))]
    (when-not (str/blank? egress-host)
      (.egressChannel b (str "aeron:udp?endpoint=" egress-host ":0")))
    (if raw?
      (doto b
        (.rawSingleShot true)
        (.messageTimeoutNs (.toNanos TimeUnit/SECONDS 5)))
      (doto b
        (.rawSingleShot false)
        (.maxRetries 64)
        (.messageTimeoutNs (.toNanos TimeUnit/SECONDS 30))))
    {:wc (WriteClient. (.build b) (make-handler results expired))
     :results results
     :expired expired
     :test test}))

(defn- reconnect!
  "Closes the dead client and builds a fresh one under a NEW clientId. A long
  SIGSTOP pause can leave the Aeron session stuck in AWAIT_PUBLICATION_CONNECTED
  with no recovery; a fresh AeronCluster connection to the healed cluster
  succeeds. The new clientId gives the resubmitted read a clean dedup namespace -
  safe only because reconnect is used for the idempotent balance probes, never
  for fund or transfer, which must not be blindly resent."
  [conn]
  (let [{:keys [^WriteClient wc test]} @conn]
    (try (.close wc) (catch Exception _ nil))
    (reset! conn (build-conn test (swap! client-id-seq inc)))))

(defn- with-reconnect
  "Runs f (submit + await) against the current connection. If the write client
  throws a connection error, rebuilds the client and retries a bounded number of
  times. For idempotent reads (probe/warmup) only - a resend is harmless."
  [conn f]
  (loop [attempt 0]
    (let [r (try
              (let [{:keys [wc results expired]} @conn]
                [:ok (f wc results expired)])
              (catch Exception e
                (if (>= attempt 3) (throw e) [:retry])))]
      (if (= :ok (first r))
        (second r)
        (do (try (reconnect! conn) (catch Exception _ nil))
            (recur (inc attempt)))))))

(defrecord LedgerdClient [conn op-timeout-ms]
  client/Client
  (open! [this test _node]
    (assoc this :conn (atom (build-conn test (swap! client-id-seq inc)))))

  (setup! [_this _test])

  (invoke! [_this _test op]
    (let [c       @conn
          ^WriteClient wc (:wc c)
          results (:results c)
          expired (:expired c)]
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
        ;; :warmup ops are identical reads during settle that keep the client
        ;; polling (ignored by the checker). Both are idempotent, so they
        ;; reconnect-and-retry if a pause leaves the session unrecoverable.
        (:probe :warmup)
        (with-reconnect conn
          (fn [^WriteClient wc results expired]
            (let [acct  (:account (:value op))
                  id-lo (.submit wc CommandType/CREDIT
                                 (long acct) (long 0) (long 0) (long 0))]
              (await-result wc results expired id-lo {:account acct} op op-timeout-ms)))))))

  (teardown! [_this _test])

  (close! [_this _test]
    (when-let [wc (:wc @conn)]
      (.close ^WriteClient wc))))

(defn client []
  (map->LedgerdClient {:op-timeout-ms 20000}))
