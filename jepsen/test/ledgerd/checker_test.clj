(ns ledgerd.checker-test
  "Unit tests for the exactly-once conservation checker. These run without a
  cluster, so the nightly workflow can validate the checker logic alongside the
  harness compile."
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [ledgerd.checker :as lc]))

(defn- valid? [history]
  (:valid? (checker/check (lc/conservation-checker) nil history nil)))

(defn- credit-ok [amount balance]
  {:type :ok, :f :credit, :value {:amount amount, :balance balance}})

(defn- credit-info [amount]
  {:type :info, :f :credit, :value {:amount amount}})

(deftest accepts-conserved-history
  (is (valid? [(credit-ok 10 10) (credit-ok 5 15)])))

(deftest rejects-lost-acknowledged-credit
  ;; Final balance 10 is below sum of acknowledged credits 15: a committed credit
  ;; was lost.
  (is (not (valid? [(credit-ok 10 10) (credit-ok 5 10)]))))

(deftest rejects-double-applied-credit
  ;; Final balance 20 exceeds the only acknowledged credit 10: it applied twice.
  (is (not (valid? [(credit-ok 10 20)]))))

(deftest accepts-applied-indeterminate-within-bounds
  ;; An :info credit of 5 applied, so the balance 15 sits within
  ;; [sum(ok)=10, sum(ok)+sum(info)=15]; that is allowed.
  (is (valid? [(credit-ok 10 15) (credit-info 5)])))

(deftest rejects-balance-above-indeterminate-upper-bound
  ;; Balance 16 exceeds everything submitted (10 ok + 5 info): impossible under
  ;; exactly-once.
  (is (not (valid? [(credit-ok 10 16) (credit-info 5)]))))

(defn- transfer-valid? [n seed history]
  (:valid? (checker/check (lc/transfer-conservation-checker n seed) nil history nil)))

(defn- probe-ok [account balance]
  {:type :ok, :f :probe, :value {:account account, :balance balance}})

(deftest transfer-accepts-conserved-snapshot
  ;; Two accounts funded 100 each (total 200); a probe sweep summing to 200,
  ;; however value is distributed, conserves the total.
  (is (transfer-valid? 2 100 [(probe-ok 1000 150) (probe-ok 1001 50)])))

(deftest transfer-rejects-value-created
  ;; Snapshot sums to 250 > funded 200: value was created.
  (is (not (transfer-valid? 2 100 [(probe-ok 1000 150) (probe-ok 1001 100)]))))

(deftest transfer-rejects-value-destroyed
  ;; Snapshot sums to 150 < funded 200: value was destroyed.
  (is (not (transfer-valid? 2 100 [(probe-ok 1000 100) (probe-ok 1001 50)]))))

(deftest transfer-rejects-incomplete-snapshot
  ;; Only one of two accounts probed: conservation cannot be confirmed even if the
  ;; single balance happens to equal the funded total.
  (is (not (transfer-valid? 2 100 [(probe-ok 1000 200)]))))
