(ns rustfs.jepsen.gap-workloads
  "Live workloads for rustfs/rustfs behaviors the original 39 names did not
  exercise. Each one returns a single observation map. The matching checker
  in `gap-checkers` is `:unknown` when that observation was not actually
  produced, and false when the invariant broke.

  Open bugs keep their assertions. A 1.0.7 run is expected to fail the cases
  called out in docs/coverage-matrix.md; those failures are the evidence."
  (:require [clojure.string :as str]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.gap-checkers :as gcheck]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net InetSocketAddress URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.nio.charset StandardCharsets]
           [java.security KeyPairGenerator Signature]
           [java.security.interfaces RSAPublicKey]
           [java.time Instant ZoneOffset ZonedDateTime]
           [java.time.format DateTimeFormatter]
           [java.time.temporal ChronoUnit]
           [java.util Base64]
           [java.util.concurrent TimeUnit]))

(def ^:private amz-fmt (DateTimeFormatter/ofPattern "yyyyMMdd'T'HHmmss'Z'"))
(def ^:private day-fmt (DateTimeFormatter/ofPattern "yyyyMMdd"))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 8000)}))

(defn- bash!
  [test node script]
  (let [res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))]
    (str/trim (str (get res node "")))))

(defn- http-send!
  [method url body headers timeout-ms]
  (let [client (-> (HttpClient/newBuilder)
                   (.connectTimeout (java.time.Duration/ofMillis timeout-ms))
                   (.build))
        req (-> (HttpRequest/newBuilder (URI/create url))
                (.timeout (java.time.Duration/ofMillis timeout-ms))
                (.method method (if (bytes? body)
                                  (HttpRequest$BodyPublishers/ofByteArray ^bytes body)
                                  (HttpRequest$BodyPublishers/ofString (str (or body "")) StandardCharsets/UTF_8))))
        _ (doseq [[k v] headers] (.header req (str k) (str v)))
        resp (.send client (.build req) (HttpResponse$BodyHandlers/ofString StandardCharsets/UTF_8))]
    {:status (.statusCode resp) :body (.body resp)
     :headers (into {} (.map (.headers resp)))}))

(defn- b64url [^bytes bs]
  (.encodeToString (.withoutPadding (Base64/getUrlEncoder)) bs))

(defn- b64-std
  "Standard Base64 with padding. S3 POST policies are not URL-safe."
  [^bytes bs]
  (.encodeToString (Base64/getEncoder) bs))

(defn- unsigned [^java.math.BigInteger n]
  (let [raw (.toByteArray n)]
    (if (and (> (alength raw) 1) (zero? (aget raw 0)))
      (java.util.Arrays/copyOfRange raw 1 (alength raw))
      raw)))

(defn- now-stamp []
  (let [z (.atZone (Instant/now) ZoneOffset/UTC)]
    {:amz (.format amz-fmt z) :day (.format day-fmt z) :z z}))

(defn- post-policy
  [bucket prefix credential amz-date extra-conditions]
  (let [expiration (.format DateTimeFormatter/ISO_INSTANT (.plus (Instant/now) 1 ChronoUnit/HOURS))
        conditions (concat [["starts-with" "$key" prefix]
                            {"bucket" bucket}
                            {"x-amz-algorithm" "AWS4-HMAC-SHA256"}
                            {"x-amz-credential" credential}
                            {"x-amz-date" amz-date}]
                           extra-conditions)]
    (str "{\"expiration\":\"" expiration "\",\"conditions\":["
         (str/join "," (map (fn [c]
                              (if (map? c)
                                (let [[k v] (first c)]
                                  (str "{\"" k "\":\"" v "\"}"))
                                (str "[\"starts-with\",\"$key\",\"" prefix "\"]")))
                            conditions))
         "]}")) )

(defn- encode-form
  [fields file-bytes]
  (let [boundary "----jepsenGapBoundary"
        head (apply str
                    (for [[k v] fields]
                      (str "--" boundary "\r\n"
                           "Content-Disposition: form-data; name=\"" k "\"\r\n\r\n"
                           v "\r\n")))
        file-head (str "--" boundary "\r\n"
                       "Content-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n"
                       "Content-Type: application/octet-stream\r\n\r\n")
        tail (str "\r\n--" boundary "--\r\n")
        hb (.getBytes (str head file-head) StandardCharsets/UTF_8)
        tb (.getBytes tail StandardCharsets/UTF_8)
        out (byte-array (+ (alength hb) (alength ^bytes file-bytes) (alength tb)))]
    (System/arraycopy hb 0 out 0 (alength hb))
    (System/arraycopy ^bytes file-bytes 0 out (alength hb) (alength ^bytes file-bytes))
    (System/arraycopy tb 0 out (+ (alength hb) (alength ^bytes file-bytes)) (alength tb))
    {:body out
     :content-type (str "multipart/form-data; boundary=" boundary)}))

(defn- browser-post!
  [endpoint bucket secret-key access-key key file-bytes extra-fields extra-conditions & {:keys [bad-signature?]}]
  (let [{:keys [amz day]} (now-stamp)
        credential (str access-key "/" day "/us-east-1/s3/aws4_request")
        policy (post-policy bucket (str/replace key #"/[^/]*$" "/") credential amz extra-conditions)
        policy-b64 (b64-std (.getBytes policy StandardCharsets/UTF_8))
        sig (if bad-signature?
              "0000000000000000000000000000000000000000000000000000000000000000"
              (admin/sign-s3-post-policy secret-key day "us-east-1" policy-b64))
        fields (concat [["key" key]
                        ["policy" policy-b64]
                        ["x-amz-algorithm" "AWS4-HMAC-SHA256"]
                        ["x-amz-credential" credential]
                        ["x-amz-date" amz]
                        ["x-amz-signature" sig]]
                       extra-fields)
        form (encode-form fields file-bytes)]
    (http-send! "POST" (str (str/replace endpoint #"/$" "") "/" bucket)
                (:body form)
                {"content-type" (:content-type form)}
                8000)))

(defn- delete-part-files!
  [test node drive-idx bucket]
  (let [dir (str (topo/data-dir drive-idx) "/" bucket)
        n (bash! test node
                 (str "if [ ! -d '" dir "' ]; then echo 0; exit 0; fi; "
                      "n=$(find '" dir "' -type f -name 'part.*' | wc -l); "
                      "find '" dir "' -type f -name 'part.*' -delete; echo $n"))]
    (try (Long/parseLong (last (str/split n #"\s+"))) (catch Throwable _ 0))))

(defn- part-file-count!
  [test node drive-idx bucket]
  (let [dir (str (topo/data-dir drive-idx) "/" bucket)
        n (bash! test node
                 (str "if [ ! -d '" dir "' ]; then echo 0; exit 0; fi; "
                      "find '" dir "' -type f -name 'part.*' | wc -l"))]
    (try (Long/parseLong (str/trim n)) (catch Throwable _ 0))))

(defn- rss-kb!
  [test node]
  (let [raw (bash! test node
                   (str "if [ -f " rdb/pid-file " ]; then "
                        "ps -o rss= -p $(cat " rdb/pid-file ") 2>/dev/null || echo 0; "
                        "else echo 0; fi"))]
    (try (Long/parseLong (str/trim raw)) (catch Throwable _ 0))))

(defn- pid!
  [test node]
  (bash! test node (str "cat " rdb/pid-file " 2>/dev/null || true")))

(defn- storage-offline
  [http test endpoint]
  (let [resp (admin/admin-request! {:http http :endpoint endpoint :method "GET"
                                    :path (:storage-info admin/paths)
                                    :access-key (:access-key test)
                                    :secret-key (:secret-key test)})
        doc (or (admin/response-json resp) (admin/parse-json (:body resp)))]
    {:status (:status resp)
     :offline (or (when (number? (get doc "offlineDisks")) (long (get doc "offlineDisks")))
                  (when (number? (get-in doc ["backend" "offlineDisks"]))
                    (long (get-in doc ["backend" "offlineDisks"]))))
     :online (or (when (number? (get doc "onlineDisks")) (long (get doc "onlineDisks")))
                 (when (number? (get-in doc ["backend" "onlineDisks"]))
                   (long (get-in doc ["backend" "onlineDisks"]))))
     :body (:body resp)}))

(defn- ready-with-zero-drives?
  "True when this endpoint answers storage info and reports no online drives,
  or every drive offline. A node that does not answer is not ready."
  [http test endpoint]
  (let [info (storage-offline http test endpoint)
        drives (:drives (get topo/topologies (:topology test)))]
    (boolean (and (<= 200 (:status info) 299)
                  (or (and (number? (:online info)) (zero? (:online info)))
                      (and (number? (:offline info))
                           (pos? (:offline info))
                           (= (:offline info) drives)))))))

(defn- term-node! [test node]
  (c/on-nodes test [node]
              (fn [_ _]
                (c/su (c/exec :start-stop-daemon :--stop :--oknodo :--pidfile rdb/pid-file
                              :--exec rdb/binary-path :--signal :TERM)))))

(defn- restart-node! [test node]
  (c/on-nodes test [node] (fn [t n] (db/start! (:db t) t n))))

(defn- read-status
  [client bucket key & {:keys [range?]}]
  (try
    (if range?
      (let [got (s3/get-object-range! client bucket key 0 15)]
        {:found? true :status 206 :sha256 (:sha256 got)})
      (let [got (s3/get-object! client bucket key)]
        {:found? true :status 200 :sha256 (:sha256 got) :metadata (:metadata got)}))
    (catch Throwable e
      (let [{:keys [status code]} (s3/classify-exception (or (.getCause e) e))]
        {:found? false :status status :code code :op (if range? :range :get)}))))

(defn- classify-or-data [e]
  (or (ex-data e) (s3/classify-exception (or (.getCause e) e))))

;; ---------------------------------------------------------------------------
;; Probes
;; ---------------------------------------------------------------------------

(defn- probe-ec0 [conn test bucket]
  (let [spec (get topo/topologies (:topology test))
        parity (:parity spec)]
    (if-not (and spec (zero? parity))
      {:parity parity :shard-removed? false :reads []}
      (let [size (topo/non-inline-object-bytes (:topology test) false)
            payload (s3/deterministic-payload-bytes 7 size)
            key "ec0/object"
            _ (s3/put-object! conn bucket key payload)
            removed (delete-part-files! test (first (:nodes test)) 1 bucket)
            full (assoc (read-status conn bucket key) :op :get)
            rng (assoc (read-status conn bucket key :range? true) :op :range)]
        {:parity parity
         :shard-removed? (pos? removed)
         :reads [full rng]}))))

(defn- probe-post [conn test bucket endpoint]
  (let [body-bytes (.getBytes "post-body" StandardCharsets/UTF_8)
        ok (browser-post! endpoint bucket (:secret-key test) (:access-key test)
                          "post/ok.txt" body-bytes
                          [["success_action_status" "204"]]
                          [{"success_action_status" "204"}])
        got (try (s3/get-object! conn bucket "post/ok.txt") (catch Throwable _ nil))
        bad (browser-post! endpoint bucket (:secret-key test) (:access-key test)
                           "post/bad.txt" body-bytes
                           [["success_action_status" "204"]]
                           [{"success_action_status" "204"}]
                           :bad-signature? true)
        redir (browser-post! endpoint bucket (:secret-key test) (:access-key test)
                             "post/redir.txt" body-bytes
                             [["success_action_redirect" "http://example.com/done"]]
                             [{"success_action_redirect" "http://example.com/done"}])]
    [{:kind :success-204 :status (:status ok)
      :body-matches? (= "post-body" (:body got))}
     {:kind :bad-signature :status (:status bad)}
     {:kind :redirect :status (:status redir)}]))

(defn- probe-post-sts [conn test bucket endpoint]
  (let [form (str "Action=AssumeRole&Version=2011-06-15"
                  "&RoleArn=" (java.net.URLEncoder/encode "arn:aws:iam::000000000000:role/jepsen" "UTF-8")
                  "&RoleSessionName=jepsen&DurationSeconds=900")
        http (admin/make-http-client 8000)]
    (try
      (let [resp (admin/admin-request! {:http http :endpoint endpoint :method "POST" :path "/"
                                        :body form
                                        :headers {"content-type" "application/x-www-form-urlencoded"}
                                        :access-key (:access-key test) :secret-key (:secret-key test)
                                        :service "sts"})
            token (second (re-find #"<SessionToken>([^<]+)</SessionToken>" (str (:body resp))))
            ak (second (re-find #"<AccessKeyId>([^<]+)</AccessKeyId>" (str (:body resp))))
            sk (second (re-find #"<SecretAccessKey>([^<]+)</SecretAccessKey>" (str (:body resp))))]
        (if-not (and (<= 200 (:status resp) 299) token ak sk)
          {:sts-available? false :assume-status (:status resp) :body (:body resp)}
          (let [bytes (.getBytes "sts-post" StandardCharsets/UTF_8)
                posted (browser-post! endpoint bucket sk ak "post/sts.txt" bytes
                                      [["success_action_status" "204"]
                                       ["x-amz-security-token" token]]
                                      [{"success_action_status" "204"}
                                       {"x-amz-security-token" token}])
                got (try (:body (s3/get-object! conn bucket "post/sts.txt")) (catch Throwable _ nil))]
            {:sts-available? true
             :form-token-only? true
             :assume-status (:status resp)
             :status (:status posted)
             :body (:body posted)
             :body-matches? (= "sts-post" got)})))
      (finally (admin/close-http-client! http)))))

(defn- latest-delete-marker? [listing key]
  (let [rows (concat (map #(assoc % :delete-marker? false) (:versions listing))
                     (map #(assoc % :delete-marker? true) (:delete-markers listing)))
        latest (filter #(and (= key (:key %)) (:latest? %)) rows)]
    {:single-latest? (= 1 (count latest))
     :latest-is-delete-marker? (boolean (and (= 1 (count latest)) (:delete-marker? (first latest))))
     :current-version-id (:version-id (first latest))}))

(defn- probe-suspended [conn bucket endpoint]
  (s3/put-bucket-versioning! conn bucket :enabled)
  (s3/put-object! conn bucket "sv/key" "v1")
  (s3/put-bucket-versioning! conn bucket :suspended)
  (s3/put-object! conn bucket "sv/key" "null-a")
  (s3/delete-object! conn bucket "sv/key")
  (s3/put-object! conn bucket "sv/key" "null-b")
  (s3/delete-object! conn bucket "sv/key")
  (let [listing (s3/list-versions! conn bucket :prefix "sv/")
        got (try (s3/get-object! conn bucket "sv/key") {:found? true} (catch Throwable _ {:found? false}))]
    (merge {:endpoint endpoint :get-found? (:found? got)}
           (latest-delete-marker? listing "sv/key"))))

(defn- one-multipart-cycle! [conn bucket key]
  (let [id (s3/create-multipart! conn bucket key)
        part (s3/upload-part! conn bucket key id 1 (byte-array 65536))]
    (s3/complete-multipart! conn bucket key id [part])
    (let [abort-id (s3/create-multipart! conn bucket (str key "-abort"))]
      (s3/abort-multipart! conn bucket (str key "-abort") abort-id))
    (try (s3/delete-object! conn bucket key) (catch Throwable _))))

(defn- probe-memory [conn test bucket]
  (let [node (first (:nodes test))
        t0 (System/currentTimeMillis)
        baseline (rss-kb! test node)
        samples (atom [{:t 0 :rss baseline :phase :baseline}])]
    (dotimes [i 4]
      (one-multipart-cycle! conn bucket (str "mem/k-" i))
      (swap! samples conj {:t (- (System/currentTimeMillis) t0)
                           :rss (rss-kb! test node)
                           :phase :during}))
    (one-multipart-cycle! conn bucket "mem/final")
    (let [reclaim (rss-kb! test node)
          all (swap! samples conj {:t (- (System/currentTimeMillis) t0) :rss reclaim :phase :after-reclaim})]
      {:baseline-rss baseline
       :reclaim-rss reclaim
       :peak-rss (apply max (map :rss all))
       :window-ms (- (System/currentTimeMillis) t0)
       :samples all})))

(defn- lock-timeout? [result]
  (or (= 503 (:status result))
      (str/includes? (str (:code result) " " (:message result)) "namespace_lock_timeout")
      (str/includes? (str (:code result) " " (:message result)) "SlowDown")))

(defn- probe-availability [conn test bucket endpoint]
  (let [payload (apply str (repeat 837 "a"))
        _ (s3/put-object! conn bucket "avail/small" payload)
        head (try (s3/head-object! conn bucket "avail/small")
                  (catch Throwable e (let [c (classify-or-data e)] {:status (:status c) :error true})))
        getr (try (let [g (s3/get-object! conn bucket "avail/small")]
                    {:status 200 :body (:body g)})
                  (catch Throwable e
                    (let [c (classify-or-data e)]
                      {:status (:status c) :code (:code c)})))
        parts (mapv (fn [i]
                      (let [t0 (System/nanoTime)]
                        (try
                          (let [id (s3/create-multipart! conn bucket (str "avail/mp-" i))]
                            (s3/abort-multipart! conn bucket (str "avail/mp-" i) id)
                            {:status 200 :latency-ms (/ (- (System/nanoTime) t0) 1e6)})
                          (catch Throwable e
                            (let [c (classify-or-data e)]
                              {:status (:status c) :latency-ms (/ (- (System/nanoTime) t0) 1e6)})))))
                    (range 6))
        spec (get topo/topologies (:topology test))
        victim (second (:nodes test))
        survivor (first (:nodes test))
        graceful (if-not (and (:survives-one-node-loss? spec) victim
                              (not= (topo/node-name victim) (topo/node-name survivor)))
                   {:skipped? true :survives? false :reason :write-quorum-lost :attempts 0 :latencies []}
                   (let [writer (node-client test survivor)]
                     (try
                       (term-node! test victim)
                       (let [puts (mapv (fn [i]
                                          (let [t0 (System/nanoTime)]
                                            (try
                                              (s3/put-object! writer bucket (str "avail/live-" i) "z")
                                              {:ok? true :latency-ms (/ (- (System/nanoTime) t0) 1e6)}
                                              (catch Throwable e
                                                (let [c (classify-or-data e)]
                                                  {:ok? false :status (:status c) :code (:code c)
                                                   :message (:message c)
                                                   :latency-ms (/ (- (System/nanoTime) t0) 1e6)})))))
                                        (range 8))]
                         {:skipped? false :survives? true :attempts (count puts)
                          :latencies (mapv :latency-ms puts)
                          :lock-timeouts (count (filter lock-timeout? puts))})
                       (finally
                         (try (s3/close-client! writer) (catch Throwable _))
                         (try (restart-node! test victim) (catch Throwable _))))))]
    {:head-gets [{:key "avail/small"
                  :head-status (or (:status head) (when (:etag head) 200))
                  :get-status (:status getr)
                  :get-code (:code getr)
                  :match? (= payload (:body getr))}]
     :multipart parts
     :graceful graceful}))

(declare marker-ok?)

(defn- probe-bootstrap [conn test bucket]
  (let [nodes (vec (:nodes test))
        victim (last nodes)
        peer (first nodes)
        http (admin/make-http-client 8000)
        drives (:drives-per-node (get topo/topologies (:topology test)))]
    (try
      (s3/put-object! conn bucket "bootstrap/marker" "marker")
      (let [rebuild (try
                      (c/on-nodes test [victim] (fn [t n] (db/kill! (:db t) t n)))
                      (bash! test victim
                             (apply str (for [i (range 1 (inc drives))]
                                          (str "find " (topo/data-dir i) " -mindepth 1 -delete 2>/dev/null || true; "))))
                      (restart-node! test victim)
                      (try (rdb/wait-ready! test victim) (catch Throwable _))
                      (let [zero? (ready-with-zero-drives? http test (topo/endpoint-url victim (:s3-port test)))]
                        {:exercised? true
                         :ready-with-zero-drives? zero?
                         :marker-readable? (and (marker-ok? test peer bucket)
                                                (marker-ok? test victim bucket))})
                      (catch Throwable e
                        {:exercised? true :ready-with-zero-drives? false :marker-readable? false
                         :error (.getMessage e)}))
            dns (try
                  (bash! test victim (str "grep -q 'jepsen-dns-spoof' /etc/hosts || "
                                          "echo '203.0.113.50 " (topo/node-name victim) " jepsen-dns-spoof' >> /etc/hosts"))
                  (restart-node! test victim)
                  (try (rdb/wait-ready! test victim) (catch Throwable _))
                  (let [zero? (ready-with-zero-drives? http test (topo/endpoint-url victim (:s3-port test)))]
                    (bash! test victim "sed -i '/jepsen-dns-spoof/d' /etc/hosts")
                    (restart-node! test victim)
                    (try (rdb/wait-ready! test victim) (catch Throwable _))
                    {:exercised? true
                     :ready-with-zero-drives? zero?
                     :restored-io? (marker-ok? test victim bucket)})
                  (catch Throwable e
                    (try (bash! test victim "sed -i '/jepsen-dns-spoof/d' /etc/hosts") (catch Throwable _))
                    {:exercised? true :ready-with-zero-drives? false :restored-io? false
                     :error (.getMessage e)}))
            fmt (try
                  (c/on-nodes test nodes (fn [t n] (db/kill! (:db t) t n)))
                  (doseq [n nodes]
                    (bash! test n
                           (apply str (for [i (range 1 (inc drives))]
                                        (str "find " (topo/data-dir i) " -mindepth 1 -delete 2>/dev/null || true; ")))))
                  (c/on-nodes test nodes (fn [t n] (db/start! (:db t) t n)))
                  (bash! test victim
                         (str "for i in 1 2 3 4 5 6 7 8 9 10; do "
                              "f=$(find /var/lib/rustfs -name format.json 2>/dev/null | head -n 1); "
                              "if [ -n \"$f\" ]; then truncate -s 8 \"$f\"; "
                              "kill -9 $(cat " rdb/pid-file ") 2>/dev/null || true; exit 0; fi; "
                              "sleep 0.2; done; exit 0"))
                  (restart-node! test victim)
                  (try (rdb/wait-ready! test victim) (catch Throwable _))
                  (let [zero? (ready-with-zero-drives? http test (topo/endpoint-url victim (:s3-port test)))
                        served? (try
                                  (rdb/wait-ready! test peer)
                                  (let [c (node-client test peer)]
                                    (try
                                      (s3/ensure-bucket! c "jepsen-fmt")
                                      (s3/put-object! c "jepsen-fmt" "k" "v")
                                      (= "v" (:body (s3/get-object! c "jepsen-fmt" "k")))
                                      (finally (s3/close-client! c))))
                                  (catch Throwable _ false))]
                    {:exercised? true
                     :ready-with-zero-drives? zero?
                     :poisoned? (not served?)})
                  (catch Throwable e
                    {:exercised? true :poisoned? true :error (.getMessage e)}))]
        {:rebuild rebuild :dns-spoof dns :format-interrupt fmt})
      (finally (admin/close-http-client! http)))))

(defn- probe-idle [test endpoint]
  (let [http (admin/make-http-client 8000)]
    (try
      (Thread/sleep 20000)
      (let [info (storage-offline http test endpoint)]
        {:has-disk-field? (or (number? (:offline info)) (number? (:online info)))
         :offline-disks (or (:offline info) 0)
         :waited-ms 20000})
      (finally (admin/close-http-client! http)))))

(defn- probe-ec1 [conn test bucket]
  (let [spec (get topo/topologies (:topology test))
        parity (:parity spec)]
    (if-not (= 1 parity)
      {:parity parity :shard-removed? false}
      (let [size (topo/non-inline-object-bytes (:topology test) false)
            key "ec1/object"
            put (s3/put-object! conn bucket key (s3/deterministic-payload-bytes 3 size))
            removed (delete-part-files! test (first (:nodes test)) 1 bucket)
            readable? (try
                        (= (:sha256 put) (:sha256 (s3/get-object! conn bucket key)))
                        (catch Throwable _ false))
            http (admin/make-http-client 15000)]
        (try
          (admin/trigger-bucket-heal! {:http http
                                       :endpoint (topo/endpoint-url (first (:nodes test)) (:s3-port test))
                                       :bucket bucket :scan-mode 2 :recursive? true
                                       :access-key (:access-key test) :secret-key (:secret-key test)
                                       :timeout-ms 20000})
          (Thread/sleep 2000)
          (finally (admin/close-http-client! http)))
        {:parity parity
         :shard-removed? (pos? removed)
         :readable? readable?
         :healed? (pos? (part-file-count! test (first (:nodes test)) 1 bucket))}))))

(defn- probe-list [conn test bucket]
  (let [n (long (:list-object-count test 2000))
        t0 (System/nanoTime)]
    (try
      (dotimes [i n]
        (s3/put-object! conn bucket (str "listp/k-" i) "x"))
      (let [listed (s3/list-objects! conn bucket :prefix "listp/")
            ms (/ (- (System/nanoTime) t0) 1e6)]
        {:requested n :listed (count listed) :status 200 :latency-ms ms
         :duplicate? (not= (count listed) (count (set (map :key listed))))})
      (catch Throwable e
        (let [c (classify-or-data e)]
          {:requested n :listed 0 :status (:status c) :latency-ms (/ (- (System/nanoTime) t0) 1e6)
           :duplicate? false})))))

(defn- probe-rolling [conn test bucket]
  (let [alt (:alt-binary test)
        node (last (:nodes test))]
    (if (str/blank? (str alt))
      {:unconfigured? true :reason :alt-binary-required}
      (do
        (s3/put-object! conn bucket "roll/marker" "kept")
        (c/on-nodes test [node]
                    (fn [_ _]
                      (c/su
                       (c/exec :cp rdb/binary-path (str rdb/binary-path ".primary"))
                       (c/upload alt rdb/binary-path)
                       (c/exec :chmod "+x" rdb/binary-path))))
        (restart-node! test node)
        (try (rdb/wait-ready! test node) (catch Throwable _))
        (let [ok? (try
                    (let [c (node-client test node)]
                      (try
                        (= "kept" (:body (s3/get-object! c bucket "roll/marker")))
                        (finally (s3/close-client! c))))
                    (catch Throwable _ false))]
          (c/on-nodes test [node]
                      (fn [_ _]
                        (c/su (c/exec :mv (str rdb/binary-path ".primary") rdb/binary-path))))
          (restart-node! test node)
          {:unconfigured? false :upgraded? true :readable? ok? :node (topo/node-name node)})))))

(defn- marker-ok? [test node bucket]
  (try
    (let [c (node-client test node)]
      (try
        (= "marker" (:body (s3/get-object! c bucket "bootstrap/marker")))
        (finally (s3/close-client! c))))
    (catch Throwable _ false)))

(defn- xml-tag [body tag]
  (second (re-find (re-pattern (str "<" tag ">([^<]+)</" tag ">")) (str body))))

(defn- probe-mixed [conn test bucket endpoint]
  (let [alt (:alt-binary test)
        node (first (:nodes test))]
    (if (str/blank? (str alt))
      {:unconfigured? true :reason :alt-binary-required}
      (try
        (let [port 9100
              data "/var/lib/rustfs-alt/data1"
              ready? (try
                     (c/on-nodes test [node]
                                 (fn [_ _]
                                   (c/su
                                    (c/exec :install :-d :-o rdb/daemon-user :-m "0755" data "/var/log/rustfs")
                                    (c/exec :find data :-mindepth 1 :-delete)
                                    (c/upload alt rdb/sidecar-binary)
                                    (c/exec :chmod "+x" rdb/sidecar-binary)
                                    (c/sudo rdb/daemon-user
                                      (cu/start-daemon!
                                       {:env {:RUSTFS_ACCESS_KEY_FILE rdb/access-key-file
                                              :RUSTFS_SECRET_KEY_FILE rdb/secret-key-file
                                              :RUSTFS_RPC_SECRET (:rpc-secret test rdb/default-rpc-secret)
                                              :RUSTFS_ADDRESS (str "0.0.0.0:" port)
                                              :RUSTFS_VOLUMES (str "http://127.0.0.1:" port data)
                                              :RUSTFS_CONSOLE_ENABLE "false"
                                              :RUSTFS_REGION "us-east-1"}
                                        :logfile "/var/log/rustfs/sidecar.log"
                                        :pidfile rdb/sidecar-pidfile
                                        :chdir "/var/lib/rustfs-alt"
                                        :make-pidfile? true}
                                       rdb/sidecar-binary
                                       "server")))))
                     (let [c (s3/make-client {:endpoint (str "http://" (topo/node-name node) ":" port)
                                             :access-key (:access-key test)
                                             :secret-key (:secret-key test)
                                             :timeout-ms 8000})]
                       (try
                         (loop [i 0]
                           (or (try (s3/ensure-bucket! c "jepsen-mixed" :versioned? true) true
                                    (catch Throwable _))
                               (when (< i 10) (Thread/sleep 500) (recur (inc i)))))
                         true
                         (finally (s3/close-client! c))))
                     (catch Throwable _ false))]
        (if-not ready?
          {:unconfigured? true :reason :sidecar-not-ready}
          (let [http (admin/make-http-client 8000)
                target (str "http://" (topo/node-name node) ":" port)]
            (try
              (let [resp (admin/set-remote-replication-target!
                          {:http http :endpoint endpoint :source-bucket bucket
                           :target-bucket "jepsen-mixed" :target-endpoint target
                           :target-access-key (:access-key test) :target-secret-key (:secret-key test)
                           :access-key (:access-key test) :secret-key (:secret-key test)})
                    arn (when (<= 200 (:status resp) 299)
                          (let [parsed (admin/response-json resp)]
                            (cond
                              (string? parsed) parsed
                              (string? (get parsed "arn")) (get parsed "arn")
                              :else (str/replace (str/trim (str (:body resp))) #"^\"|\"$" ""))))]
                (if (str/blank? (str arn))
                  {:unconfigured? true :reason :replication-target-rejected :status (:status resp)}
                  (do
                    (s3/put-bucket-versioning! conn bucket :enabled)
                    (s3/put-bucket-replication! conn bucket arn :prefix "prod/")
                    (s3/put-object! conn bucket "prod/mixed" "body")
                    (s3/delete-object! conn bucket "prod/mixed")
                    (let [tc (s3/make-client {:endpoint target
                                             :access-key (:access-key test)
                                             :secret-key (:secret-key test)
                                             :timeout-ms 8000})
                          seen (try
                                 (loop [i 0]
                                   (let [listing (try (s3/list-versions! tc "jepsen-mixed" :prefix "prod/")
                                                      (catch Throwable _ nil))
                                         dm (some #(and (= "prod/mixed" (:key %)) %)
                                                  (:delete-markers listing))]
                                     (or dm (when (< i 8) (Thread/sleep 1000) (recur (inc i))))))
                                 (finally (s3/close-client! tc)))]
                      {:unconfigured? false
                       :delete-converged? (boolean seen)
                       :target-state (if seen :delete-marker :missing)}))))
              (finally (admin/close-http-client! http))))))
        (finally
          (try
            (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su
                           (c/exec :bash :-c
                                   (str "ssd=$(command -v start-stop-daemon || echo /usr/sbin/start-stop-daemon); "
                                        "if [ -f " rdb/sidecar-pidfile " ]; then "
                                        "\"$ssd\" --stop --oknodo --retry TERM/5/KILL/5 "
                                        "--pidfile " rdb/sidecar-pidfile " --exec " rdb/sidecar-binary " || true; "
                                        "rm -f " rdb/sidecar-pidfile "; fi")))))
            (catch Throwable _)))))))

(defn- iceberg-request [http test endpoint method path body]
  (admin/admin-request! {:http http :endpoint endpoint :method method :path path
                         :body (or body "")
                         :headers (when (seq body) {"content-type" "application/json"})
                         :access-key (:access-key test) :secret-key (:secret-key test)
                         :timeout-ms 8000}))

(defn- probe-tables [conn test bucket endpoint]
  (let [http (admin/make-http-client 8000)]
    (try
      (let [cfg (iceberg-request http test endpoint "GET" "/iceberg/v1/config" nil)]
        (if-not (<= 200 (:status cfg) 299)
          {:unconfigured? true :reason :catalog-unavailable :status (:status cfg)}
          (let [doc (or (admin/parse-json (:body cfg)) {})
                prefix (or (get doc "prefix")
                           (get-in doc ["defaults" "prefix"])
                           (get-in doc ["overrides" "prefix"])
                           "warehouse")
                ns-path (str "/iceberg/v1/" prefix "/namespaces")
                _ (iceberg-request http test endpoint "POST" ns-path
                                   "{\"namespace\":[\"jepsen\"],\"properties\":{}}")
                created (iceberg-request http test endpoint "POST"
                                         (str ns-path "/jepsen/tables")
                                         (str "{\"name\":\"events\",\"schema\":{\"type\":\"struct\",\"schema-id\":0,"
                                              "\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"long\"}]}}"))]
            (if-not (<= 200 (:status created) 299)
              {:unconfigured? true :reason :create-table-rejected :status (:status created) :body (:body created)}
              (let [table (str ns-path "/jepsen/tables/events")
                    loaded (iceberg-request http test endpoint "GET" table nil)
                    meta (or (admin/parse-json (:body loaded)) {})
                    token (or (get meta "version-token") (get-in meta ["metadata" "version-token"]) "t0")
                    loc (or (get meta "metadata-location") (str "s3://" bucket "/events/metadata/v2.json"))
                    empty-body (str "{\"requirements\":[{\"type\":\"assert-ref-snapshot-id\",\"ref\":\"main\"}],"
                                    "\"updates\":[{\"action\":\"add-snapshot\",\"snapshot\":{"
                                    "\"snapshot-id\":2,\"sequence-number\":2,\"timestamp-ms\":1,"
                                    "\"manifest-list\":\"" loc "-empty\","
                                    "\"summary\":{\"operation\":\"overwrite\"},\"schema-id\":0}}],"
                                    "\"expected-version-token\":\"" token "\"}")
                    data-key "events/data/part-1"
                    _ (s3/put-object! conn bucket data-key "row")
                    file-loc (str "s3://" bucket "/" data-key)
                    full-body (str "{\"requirements\":[{\"type\":\"assert-ref-snapshot-id\",\"ref\":\"main\"}],"
                                   "\"updates\":[{\"action\":\"add-snapshot\",\"snapshot\":{"
                                   "\"snapshot-id\":3,\"sequence-number\":3,\"timestamp-ms\":2,"
                                   "\"manifest-list\":\"" file-loc "\","
                                   "\"summary\":{\"operation\":\"overwrite\",\"added-data-files\":\"1\","
                                   "\"added-files-size\":\"3\"},\"schema-id\":0}}],"
                                   "\"expected-version-token\":\"" token "\"}")
                    empty-resp (iceberg-request http test endpoint "POST" table empty-body)
                    full-resp (iceberg-request http test endpoint "POST" table full-body)
                    full-text (str (:body full-resp))
                    deleted (iceberg-request http test endpoint "DELETE" table nil)
                    after (iceberg-request http test endpoint "GET" table nil)]
                {:unconfigured? false
                 :empty-overwrite-accepted? (<= 200 (:status empty-resp) 299)
                 :nonempty-accepted? (<= 200 (:status full-resp) 299)
                 :nonempty-rejected-as-unchanged? (and (<= 400 (:status full-resp) 499)
                                                       (str/includes? full-text "requires changed files"))
                 :nonempty-status (:status full-resp)
                 :nonempty-body full-text
                 :delete-succeeded? (<= 200 (:status deleted) 299)
                 :delete-status (:status deleted)
                 :absent-after-delete? (= 404 (:status after))
                 :version-token token})))))
      (finally (admin/close-http-client! http)))))

(defn- probe-repl-guards [conn test bucket endpoint]
  (let [target-bucket (str bucket "-norepl-del")
        http (admin/make-http-client 8000)]
    (try
      (s3/put-bucket-versioning! conn bucket :enabled)
      (let [tc (node-client test (first (:nodes test)))]
        (try
          (s3/ensure-bucket! tc target-bucket :versioned? true)
          (finally (s3/close-client! tc))))
      (let [token "jepsen-session-token"
            resp (admin/set-remote-replication-target!
                  {:http http :endpoint endpoint :source-bucket bucket
                   :target-bucket target-bucket :target-endpoint endpoint
                   :target-access-key (:access-key test) :target-secret-key (:secret-key test)
                   :target-session-token token
                   :access-key (:access-key test) :secret-key (:secret-key test)})
            arn (when (<= 200 (:status resp) 299)
                  (let [parsed (admin/response-json resp)]
                    (cond
                      (string? parsed) parsed
                      (string? (get parsed "arn")) (get parsed "arn")
                      :else (str/replace (str/trim (str (:body resp))) #"^\"|\"$" ""))))
            listed (admin/admin-request! {:http http :endpoint endpoint :method "GET"
                                          :path (:list-remote-targets admin/paths)
                                          :access-key (:access-key test) :secret-key (:secret-key test)})
            listed-body (str (:body listed))]
        (if (str/blank? (str arn))
          {:unconfigured? true :reason :replication-target-rejected :status (:status resp)}
          (do
            (s3/put-bucket-replication! conn bucket arn :prefix "prod/" :delete-marker-status :disabled)
            (s3/put-object! conn bucket "prod/guard" "body")
            (Thread/sleep 2000)
            (let [before (s3/list-versions! conn target-bucket :prefix "prod/")
                  _ (s3/delete-object! conn bucket "prod/guard")
                  _ (Thread/sleep 2000)
                  after (s3/list-versions! conn target-bucket :prefix "prod/")
                  put-visible? (boolean (some #(= "prod/guard" (:key %)) (:versions before)))
                  dm? (boolean (some #(= "prod/guard" (:key %)) (:delete-markers after)))]
              {:unconfigured? false
               :session-token-sent? true
               :credentials-echoed? (str/includes? listed-body (:secret-key test))
               :session-token-echoed? (str/includes? listed-body token)
               :put-visible? put-visible?
               :source-delete-done? true
               :target-delete-marker? dm?}))))
      (finally (admin/close-http-client! http)))))

(defn- jwt-pair []
  (let [gen (KeyPairGenerator/getInstance "RSA")]
    (.initialize gen 2048)
    (let [kp (.generateKeyPair gen)
          pub ^RSAPublicKey (.getPublic kp)]
      {:private (.getPrivate kp)
       :jwk {"kty" "RSA" "alg" "RS256" "kid" "jepsen" "use" "sig"
             "n" (b64url (unsigned (.getModulus pub)))
             "e" (b64url (unsigned (.getPublicExponent pub)))}})))

(defn- sign-jwt [private header claims]
  (let [enc (fn [s] (b64url (.getBytes s StandardCharsets/UTF_8)))
        input (str (enc header) "." (enc claims))
        sig (Signature/getInstance "SHA256withRSA")]
    (.initSign sig private)
    (.update sig (.getBytes input StandardCharsets/UTF_8))
    (str input "." (b64url (.sign sig)))))

(defn- probe-oidc [test endpoint]
  (let [{:keys [private jwk]} (jwt-pair)
        server (HttpServer/create (InetSocketAddress. 0) 0)
        ctx (.createContext server "/")
        _ (.setHandler ctx (reify HttpHandler
                             (handle [_ exchange]
                               (let [path (.getPath (.getRequestURI exchange))
                                     body (cond
                                            (str/includes? path "openid-configuration")
                                            (str "{\"issuer\":\"http://" (:webhook-advertise-host test "control") ":" (.getPort (.getAddress server))
                                                 "\",\"jwks_uri\":\"http://" (:webhook-advertise-host test "control") ":" (.getPort (.getAddress server))
                                                 "/jwks\",\"id_token_signing_alg_values_supported\":[\"RS256\"]}")

                                            (str/includes? path "jwks")
                                            (str "{\"keys\":[" (str "{\"kty\":\"RSA\",\"alg\":\"RS256\",\"kid\":\"jepsen\",\"use\":\"sig\",\"n\":\""
                                                                    (get jwk "n") "\",\"e\":\"" (get jwk "e") "\"}") "]}")

                                            :else "{}")
                                     bytes (.getBytes body StandardCharsets/UTF_8)]
                                 (.sendResponseHeaders exchange 200 (alength bytes))
                                 (with-open [os (.getResponseBody exchange)]
                                   (.write os bytes))
                                 (.close exchange)))))
        _ (.start server)
        port (.getPort (.getAddress server))
        host (:webhook-advertise-host test "control")
        issuer (str "http://" host ":" port)
        env {:RUSTFS_IDENTITY_OPENID_CONFIG_URL (str issuer "/.well-known/openid-configuration")
             :RUSTFS_IDENTITY_OPENID_CLIENT_ID "jepsen-oidc"
             :RUSTFS_IDENTITY_OPENID_HIDE_FROM_UI "on"
             :RUSTFS_IDENTITY_OPENID_ALLOW_INSECURE_TRANSPORT "true"
             :RUSTFS_OUTBOUND_ALLOW_ORIGINS issuer
             :RUSTFS_IDENTITY_OPENID_ROLE_POLICY "readwrite"}
        holder (:rustfs-extra-env test)]
    (try
      (when holder (reset! holder env))
      (doseq [n (:nodes test)]
        (c/on-nodes test [n] (fn [t node] (db/kill! (:db t) t node)))
        (restart-node! test n)
        (try (rdb/wait-ready! test n) (catch Throwable _)))
      (let [now (quot (System/currentTimeMillis) 1000)
            good (sign-jwt private "{\"alg\":\"RS256\",\"kid\":\"jepsen\",\"typ\":\"JWT\"}"
                           (str "{\"iss\":\"" issuer "\",\"aud\":\"jepsen-oidc\",\"sub\":\"jepsen\","
                                "\"exp\":" (+ now 600) ",\"iat\":" now "}"))
            bad (sign-jwt private "{\"alg\":\"RS256\",\"kid\":\"jepsen\",\"typ\":\"JWT\"}"
                          (str "{\"iss\":\"" issuer "\",\"aud\":\"wrong-aud\",\"sub\":\"jepsen\","
                               "\"exp\":" (+ now 600) ",\"iat\":" now "}"))
            http (admin/make-http-client 8000)
            call (fn [token]
                   (admin/admin-request!
                    {:http http :endpoint endpoint :method "POST" :path "/"
                     :body (str "Action=AssumeRoleWithWebIdentity&Version=2011-06-15"
                                "&RoleArn=arn:aws:iam::000000000000:role/jepsen"
                                "&RoleSessionName=jepsen&WebIdentityToken="
                                (java.net.URLEncoder/encode token "UTF-8"))
                     :headers {"content-type" "application/x-www-form-urlencoded"}
                     :access-key (:access-key test) :secret-key (:secret-key test)
                     :service "sts" :timeout-ms 8000}))]
        (try
          (let [ok (call good)
                denied (call bad)
                body (str (:body ok))]
            (cond
              (= 404 (:status ok))
              {:unconfigured? true :reason :assume-role-route-missing :status 404}

              (and (<= 400 (:status ok) 499)
                   (or (str/includes? body "authorization_endpoint")
                       (str/includes? body "discovery")))
              {:unconfigured? false :discovery-rejected? true :discovery-body body
               :good-accepted? false :bad-aud-accepted? false}

              :else
              {:unconfigured? false
               :discovery-rejected? false
               :good-accepted? (and (<= 200 (:status ok) 299)
                                    (or (str/includes? body "AccessKeyId")
                                        (str/includes? body "SessionToken")))
               :good-status (:status ok)
               :bad-aud-accepted? (<= 200 (:status denied) 299)}))
          (finally (admin/close-http-client! http))))
      (catch Throwable e
        {:unconfigured? true :reason :oidc-restart-failed :error (.getMessage e)})
      (finally
        (.stop server 0)
        (when holder (reset! holder {}))))))

(defn- probe-hot-reload [conn test bucket endpoint]
  (let [node (first (:nodes test))
        before (pid! test node)
        _ (s3/put-object! conn bucket "hot/k" "v")
        http (admin/make-http-client 5000)]
    (try
      (let [attempts (mapv (fn [path]
                             (admin/admin-request! {:http http :endpoint endpoint :method "POST" :path path
                                                    :body "{}"
                                                    :headers {"content-type" "application/json"}
                                                    :access-key (:access-key test) :secret-key (:secret-key test)}))
                           ["/rustfs/admin/v3/pools/reload" "/rustfs/admin/v3/service/reload"])
            accepted (first (filter #(<= 200 (:status %) 299) attempts))
            after (pid! test node)
            listed (try (mapv :key (s3/list-objects! conn bucket :prefix "hot/")) (catch Throwable _ nil))]
        {:api-accepted? (boolean accepted)
         :api-status (:status (or accepted (last attempts)))
         :pid-before before
         :pid-after after
         :pid-changed? (and (seq before) (seq after) (not= before after))
         :list-ok? (= ["hot/k"] listed)})
      (finally (admin/close-http-client! http)))))

(defn- probe-copy [conn test bucket]
  (let [src (str bucket "-src")
        dst bucket
        c conn]
    (s3/ensure-bucket! c src)
    (s3/put-object! c src "copy/src" "copy-bytes" :metadata {"color" "blue"})
    (s3/copy-object! c src "copy/src" dst "copy/dst" :metadata {"color" "green"})
    (let [got (s3/get-object! c dst "copy/dst")
          conflict (try
                     (s3/copy-object! c src "copy/src" dst "copy/nope" :if-match "deadbeef")
                     false
                     (catch Throwable e
                       (= :precondition (:class (classify-or-data e)))))
          id (s3/create-multipart! c dst "copy/part")
          part (s3/upload-part-copy! c src "copy/src" dst "copy/part" id 1)
          _ (s3/complete-multipart! c dst "copy/part" id [part])
          part-got (s3/get-object! c dst "copy/part")
          select-body (str "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                           "<SelectObjectContentRequest xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                           "<Expression>SELECT * FROM S3Object</Expression>"
                           "<ExpressionType>SQL</ExpressionType>"
                           "<InputSerialization><JSON><Type>DOCUMENT</Type></JSON></InputSerialization>"
                           "<OutputSerialization><JSON/></OutputSerialization>"
                           "</SelectObjectContentRequest>")
          http (admin/make-http-client 8000)
          select-resp (try
                        (admin/admin-request! {:http http
                                               :endpoint (topo/endpoint-url (first (:nodes test)) (:s3-port test))
                                               :method "POST"
                                               :path (str "/" dst "/copy/src?select&select-type=2")
                                               :body select-body
                                               :headers {"content-type" "application/xml"}
                                               :access-key (:access-key test) :secret-key (:secret-key test)})
                        (finally (admin/close-http-client! http)))]
      {:sha-matches? (= (s3/sha256-hex (.getBytes "copy-bytes" StandardCharsets/UTF_8)) (:sha256 got))
       :metadata-matches? (= "green" (get (:metadata got) "color"))
       :metadata (:metadata got)
       :conflict-rejected? conflict
       :part-copy-visible? (= (:sha256 part-got) (s3/sha256-hex (.getBytes "copy-bytes" StandardCharsets/UTF_8)))
       :select-status (:status select-resp)
       :select-not-implemented? (= 501 (:status select-resp))
       :select-matched? (and (<= 200 (:status select-resp) 299)
                             (str/includes? (str (:body select-resp)) "copy-bytes"))})))

(defn- flag-304 [conn bucket key etag quoted?]
  (let [value (if quoted? (str "\"" etag "\"") etag)
        got (try (s3/get-object-conditional! conn bucket key :if-none-match value)
                 (catch Throwable e {:status (:status (classify-or-data e))}))]
    (:not-modified? got)))

(defn- probe-conditional [conn test bucket]
  (let [body "inline-meta"
        put (s3/put-object! conn bucket "cond/inline" body :metadata {"color" "blue"})
        etag (:etag put)
        match (try (s3/get-object-conditional! conn bucket "cond/inline" :if-match etag)
                   (catch Throwable e {:status (:status (classify-or-data e))}))
        wrong (try (s3/get-object-conditional! conn bucket "cond/inline" :if-match "deadbeef")
                   (catch Throwable e {:status (:status (classify-or-data e))}))]
    {:exercised? (boolean etag)
     :quoted-none-match-304 (flag-304 conn bucket "cond/inline" etag true)
     :unquoted-none-match-304 (flag-304 conn bucket "cond/inline" etag false)
     :unquoted-if-match-200 (and (= 200 (:status match)) (= body (:body match)))
     :wrong-if-match-412 (= 412 (:status wrong))
     :metadata-preserved? (= "blue" (get (:metadata match) "color"))}))

(defn- raw-create-bucket [test endpoint name headers body]
  (let [http (admin/make-http-client 8000)]
    (try
      (admin/admin-request! {:http http :endpoint endpoint :method "PUT"
                             :path (str "/" name)
                             :body (or body "")
                             :headers (merge {"content-type" "application/xml"} headers)
                             :access-key (:access-key test) :secret-key (:secret-key test)})
      (finally (admin/close-http-client! http)))))

(defn- probe-create-bucket [test endpoint]
  (let [stamp (System/nanoTime)
        plain (raw-create-bucket test endpoint (str "jepsen-plain-" stamp) {} "")
        located (raw-create-bucket test endpoint (str "jepsen-loc-" stamp) {}
                                   "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>us-east-1</LocationConstraint></CreateBucketConfiguration>")
        owned (raw-create-bucket test endpoint (str "jepsen-own-" stamp)
                                 {"x-amz-acl" "private"
                                  "x-amz-object-ownership" "BucketOwnerEnforced"}
                                 "")]
    {:variants [{:name :plain :status (:status plain) :body (:body plain)}
                {:name :location-constraint :status (:status located) :body (:body located)}
                {:name :ownership-acl :status (:status owned) :body (:body owned)}]}))

(defn- probe-presign [conn test bucket endpoint]
  (let [_ (s3/put-object! conn bucket "pre/get" "presigned")
        url (admin/presign-get-url {:endpoint endpoint :bucket bucket :key "pre/get"
                                    :access-key (:access-key test) :secret-key (:secret-key test)})
        skewed (admin/presign-get-url {:endpoint endpoint :bucket bucket :key "pre/get"
                                       :access-key (:access-key test) :secret-key (:secret-key test)
                                       :instant (.plus (Instant/now) 3 ChronoUnit/MINUTES)})
        garbage (str/replace url #"X-Amz-Date=[^&]+" "X-Amz-Date=not-a-date")
        put-url (admin/presign-get-url {:endpoint endpoint :bucket bucket :key "pre/put" :method "PUT"
                                        :access-key (:access-key test) :secret-key (:secret-key test)})
        get-resp (http-send! "GET" url nil {} 8000)
        skew-resp (http-send! "GET" skewed nil {} 8000)
        bad-resp (http-send! "GET" garbage nil {} 8000)
        put-resp (http-send! "PUT" put-url (.getBytes "put-body" StandardCharsets/UTF_8)
                             {"content-type" "application/octet-stream"} 8000)
        put-got (try (:body (s3/get-object! conn bucket "pre/put")) (catch Throwable _ nil))]
    {:get-ok? (and (= 200 (:status get-resp)) (= "presigned" (:body get-resp)))
     :get-status (:status get-resp)
     :skewed-ok? (and (= 200 (:status skew-resp)) (= "presigned" (:body skew-resp)))
     :skewed-status (:status skew-resp)
     :garbage-rejected? (= 403 (:status bad-resp))
     :garbage-status (:status bad-resp)
     :put-ok? (and (<= 200 (:status put-resp) 299) (= "put-body" put-got))
     :put-status (:status put-resp)}))

(defrecord GapClient [conn endpoint bucket kind]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (when-not (#{:create-bucket :oidc-minimal-discovery :pool-hot-reload} kind)
          (s3/ensure-bucket! c bucket
                             :versioned? (#{:suspended-versioning :replication-guards :mixed-version-replication}
                                          kind)))
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (try
      (case (:f op)
        :ec0-probe (assoc op :type :ok :value (probe-ec0 conn test bucket))
        :post-object (assoc op :type :ok :value (probe-post conn test bucket endpoint))
        :post-object-sts (assoc op :type :ok :value (probe-post-sts conn test bucket endpoint))
        :suspended-versioning (assoc op :type :ok :value (probe-suspended conn bucket endpoint))
        :memory-bound (assoc op :type :ok :value (probe-memory conn test bucket))
        :availability (assoc op :type :ok :value (probe-availability conn test bucket endpoint))
        :bootstrap (assoc op :type :ok :value (probe-bootstrap conn test bucket))
        :idle-drive (assoc op :type :ok :value (probe-idle test endpoint))
        :ec1-heal (assoc op :type :ok :value (probe-ec1 conn test bucket))
        :list-pressure (assoc op :type :ok :value (probe-list conn test bucket))
        :rolling-upgrade (assoc op :type :ok :value (probe-rolling conn test bucket))
        :mixed-replication (assoc op :type :ok :value (probe-mixed conn test bucket endpoint))
        :s3-tables-merge (assoc op :type :ok :value (probe-tables conn test bucket endpoint))
        :replication-guards (assoc op :type :ok :value (probe-repl-guards conn test bucket endpoint))
        :oidc-minimal (assoc op :type :ok :value (probe-oidc test endpoint))
        :hot-reload (assoc op :type :ok :value (probe-hot-reload conn test bucket endpoint))
        :copy-object (assoc op :type :ok :value (probe-copy conn test bucket))
        :conditional-get (assoc op :type :ok :value (probe-conditional conn test bucket))
        :create-bucket (assoc op :type :ok :value (probe-create-bucket test endpoint))
        :presign (assoc op :type :ok :value (probe-presign conn test bucket endpoint))
        :suspended-read (assoc op :type :ok :value (let [listing (s3/list-versions! conn bucket :prefix "sv/")
                                                        got (try (s3/get-object! conn bucket "sv/key")
                                                                 {:found? true}
                                                                 (catch Throwable _ {:found? false}))]
                                                    (merge {:endpoint endpoint :get-found? (:found? got)}
                                                           (latest-delete-marker? listing "sv/key")))))
      (catch Throwable e
        (assoc op :type :info :error [:gap-probe (.getMessage e)]))))

  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn)))

(defn- once [kind f checker]
  (fn [opts]
    {:client (GapClient. nil nil (:bucket opts) kind)
     :generator (gen/once {:type :invoke :f f})
     :checker checker}))

(defn post-object-workload [opts]
  {:client (GapClient. nil nil (:bucket opts) :post-object)
   :generator (gen/once {:type :invoke :f :post-object})
   :checker (gcheck/post-object-checker)})

(defn suspended-versioning-workload [opts]
  {:client (GapClient. nil nil (:bucket opts) :suspended-versioning)
   :generator (gen/once {:type :invoke :f :suspended-versioning})
   :final-generator (gen/each-node (gen/once {:type :invoke :f :suspended-read}))
   :checker (gcheck/suspended-versioning-checker)})

(def gap-workloads
  {:ec0-fail-closed (once :ec0-fail-closed :ec0-probe (gcheck/ec0-fail-closed-checker))
   :post-object post-object-workload
   :post-object-sts (once :post-object-sts :post-object-sts (gcheck/post-object-sts-checker))
   :suspended-versioning suspended-versioning-workload
   :multipart-memory-bound (once :multipart-memory-bound :memory-bound (gcheck/memory-bound-checker))
   :availability (once :availability :availability (gcheck/availability-checker))
   :bootstrap-recovery (once :bootstrap-recovery :bootstrap (gcheck/bootstrap-checker))
   :idle-drive-health (once :idle-drive-health :idle-drive (gcheck/idle-drive-checker))
   :ec1-heal (once :ec1-heal :ec1-heal (gcheck/ec1-heal-checker))
   :list-pressure (once :list-pressure :list-pressure (gcheck/list-pressure-checker))
   :rolling-upgrade (once :rolling-upgrade :rolling-upgrade (gcheck/rolling-upgrade-checker))
   :mixed-version-replication (once :mixed-version-replication :mixed-replication (gcheck/mixed-version-replication-checker))
   :s3-tables-merge (once :s3-tables-merge :s3-tables-merge (gcheck/s3-tables-merge-checker))
   :replication-guards (once :replication-guards :replication-guards (gcheck/replication-guards-checker))
   :oidc-minimal-discovery (once :oidc-minimal-discovery :oidc-minimal (gcheck/oidc-minimal-discovery-checker))
   :pool-hot-reload (once :pool-hot-reload :hot-reload (gcheck/pool-hot-reload-checker))
   :copy-object (once :copy-object :copy-object (gcheck/copy-object-checker))
   :conditional-get (once :conditional-get :conditional-get (gcheck/conditional-get-checker))
   :create-bucket-compat (once :create-bucket-compat :create-bucket (gcheck/create-bucket-checker))
   :presign-compat (once :presign-compat :presign (gcheck/presign-checker))})
