(ns hive-chroma.e2e-test
  "E2E: the default-tier Chroma suites rerun against a REAL Chroma.

   Sandbox: a throwaway chromadb/chroma container on a random 127.0.0.1 port
   (hive-chroma.e2e.sandbox/with-container), removed afterwards. Never the
   operator's Chroma on :8000.

   What it proves: hive-chroma.memory-test and
   hive-chroma.store-contract-runner-test pass on the in-memory
   IChromaTransport in the default tier; here the same deftests run with
   *backend* rebound to the vendor transport against the container. Equal
   results on both are the evidence that the stub is faithful to the provider.
   Reading by tag has its own case, which also asks each backend the raw
   filters the adapter must not rely on."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-chroma.client :as client]
            [hive-chroma.connection :as conn]
            [hive-chroma.core :as chroma]
            [hive-chroma.e2e.sandbox :as sandbox]
            [hive-chroma.memory-test :as mc]
            [hive-chroma.store-contract-runner-test :as runner]
            [hive-dsl.result :as r]
            [hive-spi.log.ports :as log]))

;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: AGPL-3.0-or-later

(defn- heartbeat? [port]
  (let [c   (java.net.http.HttpClient/newHttpClient)
        req (.build (java.net.http.HttpRequest/newBuilder
                     (java.net.URI. (str "http://127.0.0.1:" port "/api/v2/heartbeat"))))]
    (= 200 (.statusCode (.send c req (java.net.http.HttpResponse$BodyHandlers/discarding))))))

(def ^:private routed-collections
  ["hive-mcp-memory" "hive-mcp-memory-1024d" "hive-mcp-memory-4096d"])

(defn- wipe!
  "Delete the routed collections so each test starts from an empty Chroma.
   A collection that is absent is already wiped. A failed delete is logged
   and answered as an err Result, one per collection, so a suite that then
   fails on leftover rows names the delete that did not happen."
  []
  (let [results (mapv (fn [n]
                        (r/try-effect-throwable* :e2e/wipe-failed
                          (when-let [c (deref (client/get-collection n) 5000 nil)]
                            (deref (client/delete-collection c) 5000 nil))
                          n))
                      routed-collections)]
    (doseq [res results :when (r/err? res)]
      (log/warn "e2e wipe: a routed collection was not deleted:" res))
    results))

(defn- real-backend [port]
  (fn []
    (client/set-transport! (client/->SoftVendorTransport))
    (conn/configure! {:host "127.0.0.1" :port port :collection-name "hive-mcp-memory"})
    (wipe!)
    {:transport (client/->SoftVendorTransport)
     :config    {:host "127.0.0.1" :port port :collection-name "hive-mcp-memory"}}))

(defn- counts-of [ns-sym]
  (let [r (binding [clojure.test/*test-out* (java.io.StringWriter.)]
            (clojure.test/run-tests ns-sym))]
    (select-keys r [:test :fail :error])))

(defn- with-real-chroma
  "Call (f port) with a throwaway Chroma listening on 127.0.0.1:port, then
   restore the transport and the connection config."
  [f]
  (sandbox/with-container
    {:image "chromadb/chroma:latest" :container-port 8000
     :ready? heartbeat? :name-prefix "hive-e2e-chroma"}
    (fn [port]
      (let [prior     (client/transport)
            prior-cfg (select-keys (conn/get-config) [:host :port :collection-name])]
        (try
          (f port)
          (finally
            (client/set-transport! prior)
            (conn/configure! prior-cfg)
            (conn/reset-collection-cache!)))))))

(deftest ^:e2e chroma-suites-hold-on-a-real-chroma
  (with-real-chroma
    (fn [port]
      (doseq [[ns-sym backend-var] [['hive-chroma.memory-test #'mc/*backend*]
                                    ['hive-chroma.store-contract-runner-test #'runner/*backend*]]]
        (testing (str ns-sym " against Chroma on 127.0.0.1:" port)
          (let [r (with-bindings {backend-var (real-backend port)} (counts-of ns-sym))]
            (is (pos? (:test r)) "the suite ran no tests")
            (is (zero? (:fail r)) (str ns-sym " failed on a real Chroma: " r))
            (is (zero? (:error r)) (str ns-sym " errored on a real Chroma: " r))))))))

(deftest ^:e2e tags-are-read-alike-on-the-stub-and-on-a-real-chroma
  (with-real-chroma
    (fn [port]
      (doseq [[label backend] [["stub" mc/stub-backend] ["server" (real-backend port)]]]
        (testing label
          (binding [mc/*backend* backend]
            (mc/with-backend
              (fn []
                (doseq [[id tags content] [["e1" ["kanban" "todo"] "a card"]
                                           ["e2" ["kanban-notes"] "about other things"]
                                           ["e3" ["other"] "the kanban is named here only"]
                                           ["e4" ["other"] "neither"]]]
                  (chroma/index-memory-entry!
                   (mc/make-memory-entry :id id :tags tags :content content)))
                (let [coll (conn/get-or-create-collection)
                      raw  (fn [& opts]
                             (set (map :id (deref (apply client/get coll :include #{:metadatas} opts)
                                                  5000 nil))))]
                  (testing "a metadata $contains on the joined tags matches nothing, $not_contains all"
                    (is (= #{} (raw :where {:tags {:$contains "kanban"}})))
                    (is (= #{"e1" "e2" "e3" "e4"} (raw :where {:tags {:$not_contains "kanban"}}))))
                  (testing "the document text narrows, and lets look-alikes through"
                    (is (= #{"e1" "e2" "e3"} (raw :where-document {:$contains "kanban"}))))
                  (testing "query-entries keeps the whole tag only"
                    (is (= ["e1"] (mapv :id (chroma/query-entries :tags ["kanban"]))))
                    (is (= ["e1"] (mapv :id (chroma/query-entries :tags ["kanban" "todo"]))))
                    (is (= #{"e2" "e3" "e4"}
                           (set (map :id (chroma/query-entries :exclude-tags ["kanban"])))))))))))))))
