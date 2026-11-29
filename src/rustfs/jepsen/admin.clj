(ns rustfs.jepsen.admin
  "RustFS Admin v3 (`/rustfs/admin/v3/...`), S3 Bucket Replication / Lifecycle XML,
  STS/OIDC, and S3 Tables REST helper client with full AWS Signature Version 4
  (`AWS4-HMAC-SHA256`) request signing."
  (:require [clojure.string :as str])
  (:import [java.io ByteArrayOutputStream]
           [java.net URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.time Duration Instant ZoneOffset ZonedDateTime]
           [java.time.format DateTimeFormatter]
           [javax.crypto Mac]
           [javax.crypto.spec SecretKeySpec]))

(def ^:private amz-date-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd'T'HHmmss'Z'"))

(def ^:private date-stamp-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd"))

(defn- hmac-sha256
  ^bytes [^bytes key ^String data]
  (let [mac (Mac/getInstance "HmacSHA256")]
    (.init mac (SecretKeySpec. key "HmacSHA256"))
    (.doFinal mac (.getBytes data StandardCharsets/UTF_8))))

(defn- hex-bytes
  ^String [^bytes bs]
  (apply str (map #(format "%02x" (bit-and % 0xff)) bs)))

(defn- sha256-hex
  ^String [^bytes bs]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (.update md bs)
    (hex-bytes (.digest md))))

(defn sigv4-derive-key-bytes
  "Derive raw 32-byte AWS SigV4 signing key for `(secret-key, date-stamp, region, service)`."
  ^bytes [secret-key date-stamp region service]
  (-> (.getBytes (str "AWS4" secret-key) StandardCharsets/UTF_8)
      (hmac-sha256 date-stamp)
      (hmac-sha256 region)
      (hmac-sha256 service)
      (hmac-sha256 "aws4_request")))

(defn sigv4-derive-key
  "Derive hex-encoded AWS SigV4 signing key for `(secret-key, date-stamp, region, service)`."
  [secret-key date-stamp region service]
  (hex-bytes (sigv4-derive-key-bytes secret-key date-stamp region service)))

(defn- percent-decode
  "Decode `%XX` sequences in a raw query component without turning `+` into space."
  [^String s]
  (let [n (.length s)
        out (ByteArrayOutputStream. n)]
    (loop [i 0]
      (if (< i n)
        (let [ch (.charAt s i)]
          (if (and (= ch \%) (<= (+ i 3) n))
            (let [hi (Character/digit (.charAt s (inc i)) 16)
                  lo (Character/digit (.charAt s (+ i 2)) 16)]
              (if (and (>= hi 0) (>= lo 0))
                (do (.write out (+ (* 16 hi) lo))
                    (recur (+ i 3)))
                (do (.write out (int ch))
                    (recur (inc i)))))
            (let [bs (.getBytes (String/valueOf ch) StandardCharsets/UTF_8)]
              (.write out bs 0 (alength bs))
              (recur (inc i)))))
        (String. (.toByteArray out) StandardCharsets/UTF_8)))))

(defn sigv4-uri-encode
  "AWS SigV4 RFC 3986 percent-encoding (unreserved: A-Z a-z 0-9 - _ . ~)."
  [^String s]
  (let [bytes (.getBytes (percent-decode (or s "")) StandardCharsets/UTF_8)
        sb (StringBuilder. (* 2 (alength bytes)))]
    (dotimes [i (alength bytes)]
      (let [b (bit-and (aget bytes i) 0xff)]
        (if (or (<= 0x41 b 0x5a) ; A-Z
                (<= 0x61 b 0x7a) ; a-z
                (<= 0x30 b 0x39) ; 0-9
                (= b 0x2d)       ; -
                (= b 0x5f)       ; _
                (= b 0x2e)       ; .
                (= b 0x7e))      ; ~
          (.append sb (char b))
          (.append sb (format "%%%02X" b)))))
    (.toString sb)))

(defn canonical-query-string
  "Build AWS SigV4 canonical query string with RFC 3986 percent-encoded keys
  and values sorted lexicographically."
  [^String raw-query]
  (if (str/blank? raw-query)
    ""
    (->> (str/split raw-query #"&")
         (remove str/blank?)
         (map (fn [pair]
                (let [[k v] (str/split pair #"=" 2)]
                  [(sigv4-uri-encode k) (sigv4-uri-encode (or v ""))])))
         (sort-by (juxt first second))
         (map (fn [[k v]] (str k "=" v)))
         (str/join "&"))))

(defn- normalize-header-value
  [v]
  (-> (str v) str/trim (str/replace #"[ \t]+" " ")))

(defn- host-header
  [^URI uri]
  (let [h (.getHost uri)
        p (.getPort uri)
        scheme (str/lower-case (or (.getScheme uri) "http"))]
    (if (or (neg? p)
            (and (= scheme "http") (= p 80))
            (and (= scheme "https") (= p 443)))
      h
      (str h ":" p))))

(defn sign-sigv4-headers
  "Compute AWS SigV4 authentication headers (`x-amz-date`, `x-amz-content-sha256`,
  and `Authorization`) for an HTTP request, signing `host`, `x-amz-date`,
  `x-amz-content-sha256`, and all caller-supplied custom `headers`."
  [{:keys [method uri body headers access-key secret-key region service instant]
    :or {method "GET" body "" headers {} region "us-east-1" service "s3"}}]
  (let [^URI u (if (instance? URI uri) uri (URI/create (str uri)))
        ^ZonedDateTime zdt (.atZone ^Instant (or instant (Instant/now)) ZoneOffset/UTC)
        amz-date (.format amz-date-fmt zdt)
        date-stamp (.format date-stamp-fmt zdt)
        body-bytes (if (bytes? body)
                     ^bytes body
                     (.getBytes (str (or body "")) StandardCharsets/UTF_8))
        payload-hash (sha256-hex body-bytes)
        host (host-header u)
        canonical-uri (let [p (.getRawPath u)] (if (str/blank? p) "/" p))
        canonical-query (canonical-query-string (.getRawQuery u))
        custom-headers (reduce (fn [acc [k v]]
                                 (let [lk (str/lower-case (str k))]
                                   (if (= lk "authorization")
                                     acc
                                     (assoc acc lk (normalize-header-value v)))))
                               {}
                               headers)
        headers-to-sign (into (sorted-map)
                              (merge custom-headers
                                     {"host" host
                                      "x-amz-content-sha256" payload-hash
                                      "x-amz-date" amz-date}))
        canonical-headers (apply str (for [[k v] headers-to-sign]
                                       (str k ":" v "\n")))
        signed-headers (str/join ";" (keys headers-to-sign))
        canonical-req (str (str/upper-case method) "\n"
                           canonical-uri "\n"
                           canonical-query "\n"
                           canonical-headers "\n"
                           signed-headers "\n"
                           payload-hash)
        scope (str date-stamp "/" region "/" service "/aws4_request")
        string-to-sign (str "AWS4-HMAC-SHA256\n"
                            amz-date "\n"
                            scope "\n"
                            (sha256-hex (.getBytes canonical-req StandardCharsets/UTF_8)))
        signing-key (sigv4-derive-key-bytes secret-key date-stamp region service)
        signature (hex-bytes (hmac-sha256 signing-key string-to-sign))
        auth-header (str "AWS4-HMAC-SHA256 Credential=" access-key "/" scope
                         ", SignedHeaders=" signed-headers
                         ", Signature=" signature)]
    {"x-amz-date" amz-date
     "x-amz-content-sha256" payload-hash
     "Authorization" auth-header}))

(defn make-http-client
  [timeout-ms]
  (-> (HttpClient/newBuilder)
      (.connectTimeout (Duration/ofMillis (or timeout-ms 5000)))
      (.build)))

(defn admin-request!
  "Issue a SigV4-authenticated HTTP request to a RustFS Admin v3 / STS / S3
  Tables REST endpoint. Returns {:status int :body string :headers map}."
  [{:keys [^HttpClient http endpoint method path body headers access-key secret-key region service timeout-ms]
    :or {method "GET" body "" headers {} region "us-east-1" service "s3" timeout-ms 5000}}]
  (let [url (str (str/replace endpoint #"/$" "") path)
        uri (URI/create url)
        sig-headers (if (and (not (str/blank? access-key))
                             (not (str/blank? secret-key)))
                      (sign-sigv4-headers {:method method
                                           :uri uri
                                           :body body
                                           :headers headers
                                           :access-key access-key
                                           :secret-key secret-key
                                           :region region
                                           :service service})
                      {})
        cleaned-headers (into {}
                              (remove (fn [[k _]]
                                        (contains? #{"host" "x-amz-date" "x-amz-content-sha256" "authorization"}
                                                   (str/lower-case (str k)))))
                              headers)
        merged-headers (merge cleaned-headers sig-headers)
        b (-> (HttpRequest/newBuilder uri)
              (.timeout (Duration/ofMillis timeout-ms))
              (.method (str/upper-case method)
                       (if (str/blank? body)
                         (HttpRequest$BodyPublishers/noBody)
                         (HttpRequest$BodyPublishers/ofString body StandardCharsets/UTF_8))))
        _ (doseq [[k v] merged-headers]
            (.header b (str k) (str v)))
        resp (.send http (.build b) (HttpResponse$BodyHandlers/ofString StandardCharsets/UTF_8))]
    {:status (.statusCode resp)
     :body (.body resp)
     :headers (into {} (map (fn [[k v]] [(str/lower-case k) (vec v)])
                            (.map (.headers resp))))}))

;; Canonical RustFS Admin v3 API endpoint routes
(def paths
  {:info                    "/rustfs/admin/v3/info"
   :pools-list              "/rustfs/admin/v3/pools/list"
   :pools-status            "/rustfs/admin/v3/pools/status"
   :pool-decommission-start "/rustfs/admin/v3/pools/decommission"
   :pool-cancel             "/rustfs/admin/v3/pools/cancel"
   :pool-clear              "/rustfs/admin/v3/pools/clear"
   :site-repl-add           "/rustfs/admin/v3/site-replication/add"
   :site-repl-status        "/rustfs/admin/v3/site-replication/status"
   :site-repl-info          "/rustfs/admin/v3/site-replication/info"
   :set-remote-target       "/rustfs/admin/v3/set-remote-target"
   :list-remote-targets     "/rustfs/admin/v3/list-remote-targets"
   :remove-remote-target    "/rustfs/admin/v3/remove-remote-target"
   :pool-decommission       "/rustfs/admin/v3/decommission/status"
   :pool-status             "/rustfs/admin/v3/decommission/status"
   :rebalance-start         "/rustfs/admin/v3/rebalance/start"
   :rebalance-stop          "/rustfs/admin/v3/rebalance/stop"
   :rebalance-status        "/rustfs/admin/v3/rebalance/status"
   :tier                    "/rustfs/admin/v3/tier"
   :ilm-transition-run      "/rustfs/admin/v3/ilm/transition/run"
   :quota                   "/rustfs/admin/v3/get-bucket-quota"
   :audit-targets           "/rustfs/admin/v3/arn"
   :oidc-config             "/rustfs/admin/v3/info"
   :on-demand-migration     "/rustfs/admin/v3/on-demand-migration"
   :s3-tables-buckets       "/buckets"
   :scanner-status          "/rustfs/admin/v3/scanner/status"
   :data-usage              "/rustfs/admin/v3/datausageinfo"
   :heal                    "/rustfs/admin/v3/heal"
   :mrf-status              "/rustfs/admin/v3/heal"
   :delete-recovery         "/rustfs/admin/v3/scanner/status"
   :bucket-quota-usage      "/rustfs/admin/v3/get-bucket-quota"})

(defn- json-escape
  [s]
  (-> (str (or s ""))
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")))

(defn- extract-arn
  [body]
  (let [s (str/trim (str body))]
    (or (second (re-find #"\"arn\"\s*:\s*\"([^\"]+)\"" s))
        (second (re-find #"^\"(arn:[^\"]+)\"$" s))
        (when (str/starts-with? s "arn:") s))))

(defn configure-site-replication!
  "Configure active-active site replication between `local-endpoint` (`site-a`)
  and `peer-endpoint` (`site-b`) via `/rustfs/admin/v3/site-replication/add`."
  [{:keys [http local-endpoint peer-endpoint access-key secret-key timeout-ms]
    :or {timeout-ms 15000}}]
  (let [info-resp (admin-request! {:http http
                                   :endpoint local-endpoint
                                   :method "GET"
                                   :path (:site-repl-info paths)
                                   :access-key access-key
                                   :secret-key secret-key
                                   :timeout-ms timeout-ms})]
    (if (and (<= 200 (:status info-resp) 299)
             (str/includes? (str (:body info-resp)) "\"enabled\":true"))
      {:configured? true :status (:status info-resp)}
      (let [payload (format "[{\"name\":\"site-a\",\"endpoints\":\"%s\",\"accessKey\":\"%s\",\"secretKey\":\"%s\",\"skipTlsVerify\":false,\"caCertPem\":\"\"},{\"name\":\"site-b\",\"endpoints\":\"%s\",\"accessKey\":\"%s\",\"secretKey\":\"%s\",\"skipTlsVerify\":false,\"caCertPem\":\"\"}]"
                            (json-escape local-endpoint)
                            (json-escape access-key)
                            (json-escape secret-key)
                            (json-escape peer-endpoint)
                            (json-escape access-key)
                            (json-escape secret-key))
            add-resp (admin-request! {:http http
                                      :endpoint local-endpoint
                                      :method "PUT"
                                      :path (str (:site-repl-add paths) "?replicateILMExpiry=false")
                                      :headers {"Content-Type" "application/json"}
                                      :body payload
                                      :access-key access-key
                                      :secret-key secret-key
                                      :timeout-ms timeout-ms})]
        {:configured? (<= 200 (:status add-resp) 299)
         :status (:status add-resp)
         :body (:body add-resp)}))))

(defn configure-bucket-replication!
  "Register `peer-endpoint`/`target-bucket` via `set-remote-target` and install
  an S3 `ReplicationConfiguration` rule filtering `prefix` on `source-bucket`."
  [{:keys [http local-endpoint peer-endpoint source-bucket target-bucket prefix access-key secret-key timeout-ms]
    :or {prefix "" timeout-ms 15000}}]
  (let [^URI peer-uri (URI/create (if (str/includes? (str peer-endpoint) "://")
                                    (str peer-endpoint)
                                    (str "http://" peer-endpoint)))
        secure? (= "https" (str/lower-case (or (.getScheme peer-uri) "http")))
        hp (host-header peer-uri)
        target-json (format "{\"endpoint\":\"%s\",\"credentials\":{\"accessKey\":\"%s\",\"secretKey\":\"%s\"},\"targetbucket\":\"%s\",\"secure\":%s,\"skipTlsVerify\":false,\"type\":\"replication\"}"
                            (json-escape hp)
                            (json-escape access-key)
                            (json-escape secret-key)
                            (json-escape target-bucket)
                            (if secure? "true" "false"))
        t-resp (admin-request! {:http http
                                :endpoint local-endpoint
                                :method "PUT"
                                :path (str (:set-remote-target paths) "?bucket=" (sigv4-uri-encode source-bucket))
                                :headers {"Content-Type" "application/json"}
                                :body target-json
                                :access-key access-key
                                :secret-key secret-key
                                :timeout-ms timeout-ms})
        arn (when (<= 200 (:status t-resp) 299)
              (extract-arn (:body t-resp)))]
    (if (str/blank? arn)
      {:configured? false :status (:status t-resp) :body (:body t-resp)}
      (let [xml-rule (str "<ReplicationConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                          "<Role></Role>"
                          "<Rule><ID>jepsen-bucket-repl</ID><Priority>1</Priority><Status>Enabled</Status>"
                          "<Filter><Prefix>" prefix "</Prefix></Filter>"
                          "<DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication>"
                          "<ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>"
                          "<Destination><Bucket>" arn "</Bucket></Destination>"
                          "</Rule></ReplicationConfiguration>")
            r-resp (admin-request! {:http http
                                    :endpoint local-endpoint
                                    :method "PUT"
                                    :path (str "/" source-bucket "?replication=")
                                    :headers {"Content-Type" "application/xml"}
                                    :body xml-rule
                                    :access-key access-key
                                    :secret-key secret-key
                                    :timeout-ms timeout-ms})]
        {:configured? (<= 200 (:status r-resp) 299)
         :arn arn
         :status (:status r-resp)
         :body (:body r-resp)}))))

(defn configure-remote-tier!
  "Register a remote RustFS S3 cold-tier backend (`tier-name`) on `local-endpoint`
  via `PUT /rustfs/admin/v3/tier` (idempotent when `tier-name` is already present)."
  [{:keys [http local-endpoint tier-endpoint tier-name cold-bucket prefix access-key secret-key timeout-ms]
    :or {prefix "tiered/" timeout-ms 15000}}]
  (let [list-resp (admin-request! {:http http
                                   :endpoint local-endpoint
                                   :method "GET"
                                   :path (:tier paths)
                                   :access-key access-key
                                   :secret-key secret-key
                                   :timeout-ms timeout-ms})]
    (if (and (<= 200 (:status list-resp) 299)
             (str/includes? (str (:body list-resp)) (str "\"" tier-name "\"")))
      {:configured? true :tier-name tier-name :status (:status list-resp)}
      (let [tier-json (format "{\"type\":\"rustfs\",\"rustfs\":{\"name\":\"%s\",\"endpoint\":\"%s\",\"accessKey\":\"%s\",\"secretKey\":\"%s\",\"bucket\":\"%s\",\"prefix\":\"%s\",\"region\":\"\",\"storageClass\":\"\"}}"
                              (json-escape tier-name)
                              (json-escape tier-endpoint)
                              (json-escape access-key)
                              (json-escape secret-key)
                              (json-escape cold-bucket)
                              (json-escape prefix))
            put-resp (admin-request! {:http http
                                      :endpoint local-endpoint
                                      :method "PUT"
                                      :path (:tier paths)
                                      :headers {"Content-Type" "application/json"}
                                      :body tier-json
                                      :access-key access-key
                                      :secret-key secret-key
                                      :timeout-ms timeout-ms})
            already? (str/includes? (str (:body put-resp)) "TierBackendInUse")]
        {:configured? (or (<= 200 (:status put-resp) 299) already?)
         :tier-name tier-name
         :status (:status put-resp)
         :body (:body put-resp)}))))

(defn put-bucket-lifecycle-transition!
  "Install an S3 `LifecycleConfiguration` rule transitioning objects matching
  `prefix` in `bucket` to `storage-class` after `days` days."
  [{:keys [http endpoint bucket rule-id prefix storage-class days access-key secret-key timeout-ms]
    :or {rule-id "jepsen-tier-rule" prefix "" days 0 timeout-ms 10000}}]
  (let [xml-body (str "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                      "<Rule><ID>" rule-id "</ID><Status>Enabled</Status>"
                      "<Filter><Prefix>" prefix "</Prefix></Filter>"
                      "<Transition><Days>" (long days) "</Days>"
                      "<StorageClass>" storage-class "</StorageClass></Transition>"
                      "</Rule></LifecycleConfiguration>")
        resp (admin-request! {:http http
                              :endpoint endpoint
                              :method "PUT"
                              :path (str "/" bucket "?lifecycle=")
                              :headers {"Content-Type" "application/xml"}
                              :body xml-body
                              :access-key access-key
                              :secret-key secret-key
                              :timeout-ms timeout-ms})]
    {:configured? (<= 200 (:status resp) 299)
     :status (:status resp)
     :body (:body resp)}))

(defn trigger-ilm-transition!
  "Best-effort trigger of immediate ILM cold-tier transition on `bucket`."
  [{:keys [http endpoint bucket access-key secret-key timeout-ms]
    :or {timeout-ms 10000}}]
  (try
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "POST"
                     :path (str (:ilm-transition-run paths) "?bucket=" (sigv4-uri-encode bucket))
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})
    (catch Throwable _
      {:status 0 :body ""})))

(defn configure-bucket-quota!
  "Configure a `HARD` or `FIFO` capacity quota (`quota-bytes`) on `bucket` via
  `PUT /rustfs/admin/v3/quota/<bucket>` (falling back to `set-bucket-quota`)."
  [{:keys [http endpoint bucket quota-bytes quota-type access-key secret-key timeout-ms]
    :or {quota-type "HARD" timeout-ms 10000}}]
  (let [payload (format "{\"quota\":%d,\"quota_type\":\"%s\"}"
                        (long quota-bytes)
                        (json-escape quota-type))
        r1 (admin-request! {:http http
                            :endpoint endpoint
                            :method "PUT"
                            :path (str "/rustfs/admin/v3/quota/" (sigv4-uri-encode bucket))
                            :headers {"Content-Type" "application/json"}
                            :body payload
                            :access-key access-key
                            :secret-key secret-key
                            :timeout-ms timeout-ms})]
    (if (<= 200 (:status r1) 299)
      {:configured? true :limit-bytes (long quota-bytes) :status (:status r1)}
      (let [r2 (admin-request! {:http http
                                :endpoint endpoint
                                :method "PUT"
                                :path (str "/rustfs/admin/v3/set-bucket-quota?bucket=" (sigv4-uri-encode bucket))
                                :headers {"Content-Type" "application/json"}
                                :body payload
                                :access-key access-key
                                :secret-key secret-key
                                :timeout-ms timeout-ms})]
        {:configured? (<= 200 (:status r2) 299)
         :limit-bytes (long quota-bytes)
         :status (:status r2)
         :body (:body r2)}))))

(defn- capability-proof-transient?
  [{:keys [status body]}]
  (or (= status 503)
      (and (= status 500)
           (str/includes? (str body) "requires a live fleet capability proof"))))

(defn start-pool-decommission!
  "Trigger `POST /rustfs/admin/v3/pools/decommission?pool=<pool-id>&by-id=true`,
  retrying transient 503 / fleet-capability-proof responses up to `budget-ms`."
  [{:keys [http endpoint pool-id access-key secret-key budget-ms]
    :or {pool-id 0 budget-ms 90000}}]
  (let [path (format "%s?pool=%d&by-id=true" (:pool-decommission-start paths) (long pool-id))
        deadline (+ (System/currentTimeMillis) (long budget-ms))]
    (loop [delay-ms 500]
      (let [resp (try
                   (admin-request! {:http http
                                    :endpoint endpoint
                                    :method "POST"
                                    :path path
                                    :access-key access-key
                                    :secret-key secret-key
                                    :timeout-ms 60000})
                   (catch java.net.http.HttpTimeoutException _
                     {:status 503 :body "client-timeout-awaiting-fleet-proof"}))]
        (cond
          (<= 200 (:status resp) 299)
          resp

          (and (capability-proof-transient? resp)
               (< (System/currentTimeMillis) deadline))
          (do
            (Thread/sleep delay-ms)
            (recur (min 2000 (* 2 delay-ms))))

          :else
          (throw (ex-info "Failed to start RustFS pool decommission."
                          {:path path :status (:status resp) :body (:body resp)})))))))

(defn start-pool-rebalance!
  "Trigger `POST /rustfs/admin/v3/rebalance/start`, retrying transient 503 /
  fleet-capability-proof responses up to `budget-ms`."
  [{:keys [http endpoint access-key secret-key budget-ms]
    :or {budget-ms 90000}}]
  (let [path (:rebalance-start paths)
        deadline (+ (System/currentTimeMillis) (long budget-ms))]
    (loop [delay-ms 500]
      (let [resp (try
                   (admin-request! {:http http
                                    :endpoint endpoint
                                    :method "POST"
                                    :path path
                                    :access-key access-key
                                    :secret-key secret-key
                                    :timeout-ms 60000})
                   (catch java.net.http.HttpTimeoutException _
                     {:status 503 :body "client-timeout-awaiting-fleet-proof"}))]
        (cond
          (<= 200 (:status resp) 299)
          resp

          (and (capability-proof-transient? resp)
               (< (System/currentTimeMillis) deadline))
          (do
            (Thread/sleep delay-ms)
            (recur (min 2000 (* 2 delay-ms))))

          :else
          (throw (ex-info "Failed to start RustFS cross-pool rebalance."
                          {:path path :status (:status resp) :body (:body resp)})))))))
