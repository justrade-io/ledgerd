(ns ledgerd.checker
  "Checkers for LEDGERD histories."
  (:require [jepsen.checker :as checker]))

(defn conservation-checker
  "Exactly-once value conservation for the single-account credit counter, robust
  to faults.

  The account starts empty and every credit adds its amount. A credit that
  returns :ok committed and must appear in the final balance exactly once. A
  credit that returns :info (timeout or leader change) is indeterminate: under
  exactly-once semantics it applied either zero or one time, never more. So the
  final balance must lie within:

    sum(:ok amounts)  <=  final balance  <=  sum(:ok amounts) + sum(:info amounts)

  The balance a credit returns is LEDGERD's post-apply state in log order, which
  is the linearizable observation point (plain reads are served by the
  eventually-consistent read replica). The highest balance any :ok credit
  observed is the final balance, provided at least one :ok credit lands after the
  last fault heals.

  A balance below the lower bound means an acknowledged credit was lost; a
  balance above the upper bound means a credit was applied more than once. Either
  breaks exactly-once."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [credit?     #(= :credit (:f %))
            oks         (->> history (filter #(= :ok (:type %)))   (filter credit?) (map :value))
            infos       (->> history (filter #(= :info (:type %))) (filter credit?) (map :value))
            ok-total    (reduce + 0 (map :amount oks))
            info-total  (reduce + 0 (map :amount infos))
            balances    (keep :balance oks)
            max-balance (reduce max 0 balances)
            missing     (count (filter #(nil? (:balance %)) oks))
            lower       ok-total
            upper       (+ ok-total info-total)]
        {:valid?           (and (<= lower max-balance upper)
                                (zero? missing))
         :ok-credits       (count oks)
         :info-credits     (count infos)
         :ok-total         ok-total
         :info-total       info-total
         :max-balance      max-balance
         :bounds           [lower upper]
         :missing-balances missing}))))

(defn transfer-conservation-checker
  "Global value conservation for the multi-account transfer workload.

  Funding credits each of the n accounts with the same seed, so the engine-wide
  total is fixed at (* n seed). A TRANSFER moves value between accounts and never
  changes the total, whatever its outcome: an :ok transfer applied once, a :fail
  transfer (an overdraft, say) did not apply, and an :info transfer applied zero
  or one time - every case conserves the sum. So once the load stops and every
  fault heals, a quiescent snapshot of all balances must equal the funded total
  exactly, with no tolerance window (unlike the single-account credit bounds).

  The snapshot is the final sweep of :probe ops - a CREDIT of 0 per account whose
  ack returns the post-apply balance in consensus-log order. The sweep runs after
  a settle phase with no concurrent transfers, so the per-account probes form a
  consistent cut. A sum below the funded total means value was destroyed; above
  means value was created; either breaks conservation. A snapshot missing any
  account cannot confirm conservation and is rejected."
  [n seed]
  (let [expected (* (long n) (long seed))]
    (reify checker/Checker
      (check [_ _test history _opts]
        (let [probe?   #(= :probe (:f %))
              probes   (->> history (filter #(= :ok (:type %))) (filter probe?) (map :value))
              by-acct  (reduce (fn [m {:keys [account balance]}]
                                 (if (nil? balance) m (assoc m account balance)))
                               {} probes)
              observed (reduce + 0 (vals by-acct))
              probed   (count by-acct)]
          {:valid?         (and (= probed (long n)) (= observed expected))
           :accounts       (long n)
           :probed         probed
           :expected-total expected
           :observed-total observed
           :difference     (- observed expected)})))))
