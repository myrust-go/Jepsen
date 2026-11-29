(ns rustfs.jepsen.admin
  "RustFS Admin v3 (`/rustfs/admin/v3/...`), STS/OIDC, and S3 Tables REST
  helper client with full AWS Signature Version 4 (`AWS4-HMAC-SHA256`) request
  signing."
  (:require [clojure.string :as str])
  (:import [java.net URI URLEncoder]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.time Duration Instant ZoneOffset ZonedDateTime]
           [java.time.format DateTimeFormatter]
           [javax.crypto Mac]
           [javax.crypto.spec SecretKeySpec]
           [software.amazon.awssdk.protocols.jsoncore JsonNode JsonNodeParser]))

(def ^:private amz-date-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd'T'HHmmss'Z'"))

(def ^:private date-stamp-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd"))

(def ^:private json-parser (JsonNodeParser/create))

(defn- json-value [^JsonNode node]
  (cond
    (.isObject node) (into {} (map (fn [[k v]] [k (json-value v)])) (.asObject node))
    (.isArray node) (mapv json-value (.asArray node))
    (.isString node) (.asString node)
    (.isBoolean node) (.asBoolean node)
    (.isNumber node) (bigdec (.asNumber node))))

(defn response-json
  "Decode JSON evidence from a successful Admin HTTP response."
  [{:keys [status body]}]
  (when (and (number? status) (<= 200 status 299) (string? body))
    (try
      (json-value (.parse json-parser ^String body))
      (catch RuntimeException _ nil))))

(defn- escape-json-string
  [^String s]
  (let [sb (StringBuilder. "\"")]
    (dotimes [i (.length s)]
      (let [ch (.charAt s i)]
        (case ch
          \" (.append sb "\\\"")
          \\ (.append sb "\\\\")
          \backspace (.append sb "\\b")
          \formfeed (.append sb "\\f")
          \newline (.append sb "\\n")
          \return (.append sb "\\r")
          \tab (.append sb "\\t")
          (if (< (int ch) 0x20)
            (.append sb (format "\\u%04x" (int ch)))
            (.append sb ch)))))
    (.append sb "\"")
    (.toString sb)))

(defn json-encode
  "Encode a Clojure data structure (map, sequential, string, keyword, boolean,
  number, nil) as a compact JSON string without external JSON libraries."
  [v]
  (cond
    (nil? v) "null"
    (boolean? v) (if v "true" "false")
    (number? v) (str v)
    (string? v) (escape-json-string v)
    (keyword? v) (escape-json-string (name v))
    (map? v) (str "{"
                  (str/join "," (map (fn [[k val]]
                                       (str (escape-json-string (if (keyword? k) (name k) (str k)))
                                            ":"
                                            (json-encode val)))
                                     v))
                  "}")
    (sequential? v) (str "[" (str/join "," (map json-encode v)) "]")
    :else (escape-json-string (str v))))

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

(defn- canonical-query-string
  [^String raw-query]
  (if (str/blank? raw-query)
    ""
    (->> (str/split raw-query #"&")
         (remove str/blank?)
         (map (fn [pair]
                (let [[k v] (str/split pair #"=" 2)]
                  [k (or v "")])))
         (sort-by (juxt first second))
         (map (fn [[k v]] (str k "=" v)))
         (str/join "&"))))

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
  and `Authorization`) for an HTTP request.

  Includes `host`, `x-amz-content-sha256`, `x-amz-date`, plus any caller-provided
  `x-amz-*` headers (e.g., `x-amz-security-token`) and `content-type` in sorted
  canonical header order so AWS SigV4 matches RustFS server verification."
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
        extra-signed (into {}
                           (for [[k v] headers
                                 :let [lk (str/lower-case (name k))]
                                 :when (and (some? v)
                                            (or (str/starts-with? lk "x-amz-")
                                                (= lk "content-type"))
                                            (not (#{"x-amz-date" "x-amz-content-sha256"} lk)))]
                             [lk (str/trim (str v))]))
        header-map (into (sorted-map)
                         (merge {"host" host
                                 "x-amz-content-sha256" payload-hash
                                 "x-amz-date" amz-date}
                                extra-signed))
        canonical-headers (apply str (map (fn [[k v]] (str k ":" v "\n")) header-map))
        signed-headers (str/join ";" (keys header-map))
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

(defn close-http-client!
  "Close a `java.net.http.HttpClient` when running on JDK 21+ (`AutoCloseable`),
  safely no-oping on JDK 17."
  [http]
  (when (instance? java.lang.AutoCloseable http)
    (try (.close ^java.lang.AutoCloseable http) (catch Throwable _))))

(defn- body-publisher
  [body]
  (cond
    (nil? body) (HttpRequest$BodyPublishers/noBody)
    (bytes? body) (if (zero? (alength ^bytes body))
                    (HttpRequest$BodyPublishers/noBody)
                    (HttpRequest$BodyPublishers/ofByteArray ^bytes body))
    (str/blank? (str body)) (HttpRequest$BodyPublishers/noBody)
    :else (HttpRequest$BodyPublishers/ofString (str body) StandardCharsets/UTF_8)))

(defn admin-request!
  "Issue a SigV4-authenticated HTTP request to a RustFS Admin v3/v4, STS, or
  Iceberg Table Catalog REST endpoint. Returns {:status int :body string :headers map}."
  [{:keys [^HttpClient http endpoint method path body headers access-key secret-key region service timeout-ms]
    :or {method "GET" body "" headers {} region "us-east-1" service "s3" timeout-ms 5000}}]
  (let [url (str (str/replace endpoint #"/$" "") path)
        uri (URI/create url)
        norm-headers (into {} (map (fn [[k v]] [(str/lower-case (name k)) (str v)])) headers)
        sig-headers (if (and (not (str/blank? access-key))
                             (not (str/blank? secret-key)))
                      (sign-sigv4-headers {:method method
                                           :uri uri
                                           :body body
                                           :headers norm-headers
                                           :access-key access-key
                                           :secret-key secret-key
                                           :region region
                                           :service service})
                      {})
        merged-headers (merge norm-headers sig-headers)
        b (-> (HttpRequest/newBuilder uri)
              (.timeout (Duration/ofMillis timeout-ms))
              (.method (str/upper-case method) (body-publisher body)))
        _ (doseq [[k v] merged-headers]
            (.header b (str k) (str v)))
        resp (.send http (.build b) (HttpResponse$BodyHandlers/ofString StandardCharsets/UTF_8))]
    {:status (.statusCode resp)
     :body (.body resp)
     :headers (into {} (map (fn [[k v]] [(str/lower-case k) (vec v)])
                            (.map (.headers resp))))}))

;; Canonical RustFS Admin v3/v4 & Iceberg Table Catalog routes
;; Cross-verified against `rustfs/src/admin/route_registration_test.rs`.
(def paths
  {:info                    "/rustfs/admin/v3/info"
   :storage-info            "/rustfs/admin/v3/storageinfo"
   :health-info             "/rustfs/admin/v3/healthinfo"
   :pools-list              "/rustfs/admin/v3/pools/list"
   :pools-status            "/rustfs/admin/v3/pools/status"
   :pool-decommission-start "/rustfs/admin/v3/pools/decommission"
   :pool-cancel             "/rustfs/admin/v3/pools/cancel"
   :pool-clear              "/rustfs/admin/v3/pools/clear"
   :pool-maintenance-status "/rustfs/admin/v3/pools/maintenance/status"
   :pool-maintenance-enter  "/rustfs/admin/v3/pools/maintenance/enter"
   :pool-maintenance-exit   "/rustfs/admin/v3/pools/maintenance/exit"
   :pool-config-check       "/rustfs/admin/v3/pools/config/check"
   :pool-preflight          "/rustfs/admin/v3/pools/preflight"
   :pool-reload             "/rustfs/admin/v3/pools/reload"
   :site-repl-status        "/rustfs/admin/v3/site-replication/status"
   :site-repl-info          "/rustfs/admin/v3/site-replication/info"
   :pool-decommission       "/rustfs/admin/v3/decommission/status"
   :pool-status             "/rustfs/admin/v3/decommission/status"
   :rebalance-start         "/rustfs/admin/v3/rebalance/start"
   :rebalance-stop          "/rustfs/admin/v3/rebalance/stop"
   :rebalance-status        "/rustfs/admin/v3/rebalance/status"
   :tier                    "/rustfs/admin/v3/tier"
   :tier-stats              "/rustfs/admin/v3/tier-stats"
   :quota                   "/rustfs/admin/v3/get-bucket-quota"
   :set-bucket-quota        "/rustfs/admin/v3/set-bucket-quota"
   :audit-targets           "/rustfs/admin/v3/audit/target/list"
   :notification-arns       "/rustfs/admin/v3/target/arns"
   :notification-targets    "/rustfs/admin/v3/target/list"
   :oidc-config             "/rustfs/admin/v3/oidc/config"
   :oidc-providers          "/rustfs/admin/v3/oidc/providers"
   :oidc-validate           "/rustfs/admin/v3/oidc/validate"
   :on-demand-migration     "/rustfs/admin/v3/on-demand-migration"
   :set-remote-target       "/rustfs/admin/v3/set-remote-target"
   :list-remote-targets     "/rustfs/admin/v3/list-remote-targets"
   :remove-remote-target    "/rustfs/admin/v3/remove-remote-target"
   :replication-metrics     "/rustfs/admin/v3/replicationmetrics"
   :replication-mrf         "/rustfs/admin/v3/replication/mrf"
   :ilm-transition-run      "/rustfs/admin/v3/ilm/transition/run"
   :s3-tables-config        "/iceberg/v1/config"
   :s3-tables-buckets       "/iceberg/v1/buckets"
   :scanner-status          "/rustfs/admin/v3/scanner/status"
   :ilm-expiry-status       "/rustfs/admin/v3/ilm/expiry/status"
   :data-usage              "/rustfs/admin/v3/datausageinfo"
   :heal                    "/rustfs/admin/v3/heal/"
   :background-heal-status  "/rustfs/admin/v3/background-heal/status"
   :mrf-status              "/rustfs/admin/v4/heal/mrf/cluster"
   :mrf-responsibilities    "/rustfs/admin/v4/heal/mrf/cluster/responsibilities"
   :delete-recovery         "/rustfs/admin/v3/scanner/status"
   :bucket-quota-usage      "/rustfs/admin/v3/get-bucket-quota"
   :top-locks               "/rustfs/admin/v3/top/locks"
   :object-data-cache-stats "/rustfs/admin/v3/object-data-cache/stats"
   :object-data-cache-flush "/rustfs/admin/v3/object-data-cache/flush"})

(defn- encode-segment [s]
  (URLEncoder/encode ^String (str s) StandardCharsets/UTF_8))

(defn migration-status-path [bucket]
  (str (:on-demand-migration paths) "/" (encode-segment bucket) "/status"))

(defn heal-bucket-path
  "Build `POST /rustfs/admin/v3/heal/{bucket}` (with optional prefix)."
  ([bucket]
   (str "/rustfs/admin/v3/heal/" (encode-segment bucket)))
  ([bucket prefix]
   (if (str/blank? prefix)
     (heal-bucket-path bucket)
     (str "/rustfs/admin/v3/heal/" (encode-segment bucket) "/" prefix))))

(defn quota-bucket-path [bucket]
  (str "/rustfs/admin/v3/quota/" (encode-segment bucket)))

(defn quota-stats-path [bucket]
  (str "/rustfs/admin/v3/quota-stats/" (encode-segment bucket)))

(defn quota-check-path [bucket]
  (str "/rustfs/admin/v3/quota-check/" (encode-segment bucket)))

(defn get-bucket-quota-path [bucket]
  (str (:quota paths) "?bucket=" (encode-segment bucket)))

(defn table-bucket-path [warehouse]
  (str (:s3-tables-buckets paths) "/" (encode-segment warehouse)))

(defn trigger-bucket-heal!
  "Trigger `POST /rustfs/admin/v3/heal/{bucket}` with deep bitrot scan (`scanMode: 2`)
  or normal scan (`scanMode: 1`)."
  [{:keys [http endpoint bucket prefix scan-mode recursive? dry-run? access-key secret-key timeout-ms]
    :or {scan-mode 2 recursive? true dry-run? false timeout-ms 30000}}]
  (let [body (format "{\"recursive\":%s,\"dryRun\":%s,\"remove\":false,\"recreate\":false,\"scanMode\":%d,\"updateParity\":false,\"nolock\":false}"
                     (boolean recursive?) (boolean dry-run?) (long scan-mode))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "POST"
                     :path (heal-bucket-path bucket prefix)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn set-bucket-quota!
  "Configure a bucket quota via `PUT /rustfs/admin/v3/quota/{bucket}`."
  [{:keys [http endpoint bucket quota-bytes quota-type access-key secret-key timeout-ms]
    :or {quota-type "hard" timeout-ms 10000}}]
  (let [body (format "{\"quota\":%d,\"quota_type\":\"%s\"}" (long quota-bytes) (name quota-type))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (quota-bucket-path bucket)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn get-bucket-quota-stats!
  "Read bucket quota usage statistics via `GET /rustfs/admin/v3/quota-stats/{bucket}`."
  [{:keys [http endpoint bucket access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "GET"
                   :path (quota-stats-path bucket)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn get-top-locks!
  "Inspect active distributed locks via `GET /rustfs/admin/v3/top/locks`."
  [{:keys [http endpoint access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "GET"
                   :path (:top-locks paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn get-object-data-cache-stats!
  "Inspect object data cache telemetry via `GET /rustfs/admin/v3/object-data-cache/stats`."
  [{:keys [http endpoint access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "GET"
                   :path (:object-data-cache-stats paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn validate-oidc-token!
  "Submit a JWT token to `POST /rustfs/admin/v3/oidc/validate` to verify fail-closed validation."
  [{:keys [http endpoint token provider-id access-key secret-key timeout-ms]
    :or {provider-id "default" timeout-ms 5000}}]
  (let [body (format "{\"provider_id\":\"%s\",\"token\":\"%s\"}" provider-id token)]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "POST"
                     :path (:oidc-validate paths)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn- json-escape
  [s]
  (-> (str s)
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")))

(defn notification-target-path
  [target-type target-name]
  (str "/rustfs/admin/v3/target/" (encode-segment target-type) "/" (encode-segment target-name)))

(defn set-webhook-notification-target!
  "Register or update a RustFS `notify_webhook` target via
  `PUT /rustfs/admin/v3/target/notify_webhook/{target_name}`."
  [{:keys [http endpoint target-name webhook-url queue-limit access-key secret-key timeout-ms]
    :or {target-name "jepsen" queue-limit 10000 timeout-ms 10000}}]
  (let [body (format "{\"key_values\":[{\"key\":\"enable\",\"value\":\"on\"},{\"key\":\"endpoint\",\"value\":\"%s\"},{\"key\":\"queue_limit\",\"value\":\"%d\"}]}"
                     (json-escape webhook-url) (long queue-limit))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (notification-target-path "notify_webhook" target-name)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn remove-webhook-notification-target!
  [{:keys [http endpoint target-name access-key secret-key timeout-ms]
    :or {target-name "jepsen" timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "DELETE"
                   :path (notification-target-path "notify_webhook" target-name)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn list-notification-arns!
  [{:keys [http endpoint access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "GET"
                   :path (:notification-arns paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn set-remote-replication-target!
  "Register a bucket replication target via `PUT /rustfs/admin/v3/set-remote-target?bucket=<src>`."
  [{:keys [http endpoint source-bucket target-bucket target-endpoint target-access-key target-secret-key
           region sync? access-key secret-key timeout-ms]
    :or {region "us-east-1" sync? false timeout-ms 10000}}]
  (let [body (format (str "{\"sourcebucket\":\"%s\",\"targetbucket\":\"%s\","
                          "\"endpoint\":\"%s\",\"credentials\":{\"accessKey\":\"%s\",\"secretKey\":\"%s\"},"
                          "\"type\":\"replication\",\"region\":\"%s\",\"path\":\"auto\",\"api\":\"s3v4\","
                          "\"secure\":false,\"replicationSync\":%s}")
                     (json-escape source-bucket)
                     (json-escape target-bucket)
                     (json-escape target-endpoint)
                     (json-escape target-access-key)
                     (json-escape target-secret-key)
                     (json-escape region)
                     (boolean sync?))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (str (:set-remote-target paths) "?bucket=" (encode-segment source-bucket))
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn get-replication-metrics!
  [{:keys [http endpoint bucket access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "GET"
                   :path (str (:replication-metrics paths) "?bucket=" (encode-segment bucket))
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn add-s3-tier!
  "Register a remote S3 cold storage tier via `PUT /rustfs/admin/v3/tier`."
  [{:keys [http endpoint tier-name target-endpoint target-bucket prefix target-access-key target-secret-key
           region access-key secret-key timeout-ms]
    :or {prefix "cold/" region "us-east-1" timeout-ms 10000}}]
  (let [body (format (str "{\"type\":\"s3\",\"s3\":{\"name\":\"%s\",\"endpoint\":\"%s\","
                          "\"accessKey\":\"%s\",\"secretKey\":\"%s\",\"bucket\":\"%s\","
                          "\"prefix\":\"%s\",\"region\":\"%s\"}}")
                     (json-escape tier-name)
                     (json-escape target-endpoint)
                     (json-escape target-access-key)
                     (json-escape target-secret-key)
                     (json-escape target-bucket)
                     (json-escape prefix)
                     (json-escape region))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (:tier paths)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn trigger-ilm-transition-run!
  "Trigger synchronous or asynchronous ILM transition execution via
  `POST /rustfs/admin/v3/ilm/transition/run?bucket=<bucket>&tier=<tier>&async=false`."
  [{:keys [http endpoint bucket prefix tier async? access-key secret-key timeout-ms]
    :or {async? false timeout-ms 30000}}]
  (let [qs (->> (cond-> [(str "bucket=" (encode-segment bucket))
                         (str "async=" (boolean async?))]
                  (seq prefix) (conj (str "prefix=" (encode-segment prefix)))
                  (seq tier) (conj (str "tier=" (encode-segment tier))))
                (str/join "&"))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "POST"
                     :path (str (:ilm-transition-run paths) "?" qs)
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn get-storage-info!
  [{:keys [http endpoint access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "GET"
                   :path (:storage-info paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn pool-entries [document]
  (cond
    (vector? document) document
    (vector? (get document "pools")) (get document "pools")))

(defn- positive-counter? [n]
  (and (number? n) (pos? n)))

(defn movement-state
  "Interpret a documented movement status for the requested pool or rebalance ID."
  [mode identity document]
  (let [pools (pool-entries document)]
    (case mode
      :decommission
      (let [matches (filter #(and (number? identity) (number? (get % "id"))
                                  (== identity (get % "id"))) pools)
            pool (when (= 1 (count matches)) (first matches))
            details (get pool "decommissionInfo")]
        (cond
          (or (true? (get details "failed")) (true? (get details "canceled"))) :failed
          (and (= "Complete" (get pool "status"))
               (= "Decommissioned" (get pool "poolStatus"))
               (true? (get details "complete"))
               (every? false? (map details ["failed" "canceled" "queued"]))
               (empty? (get details "queuedBuckets"))
               (positive-counter? (get details "objectsDecommissioned"))) :completed
          (#{"Running" "Started" "InProgress"} (get pool "status")) :active
          :else :unknown))

      :rebalance
      (let [statuses (mapv #(get % "status") pools)
            moved? (fn [pool]
                     (some #(positive-counter? (get-in pool ["progress" %]))
                           ["objects" "versions" "bytes"]))]
        (cond
          (or (not (string? identity)) (str/blank? identity)
              (not= identity (get document "id")) (empty? pools)) :unknown
          (some #{"Failed" "Stopped"} statuses) :failed
          (some #{"Started"} statuses) :active
          (and (every? #{"Completed" "None"} statuses)
               (some #(and (= "Completed" (get % "status")) (moved? %)) pools)) :completed
          :else :unknown))

      :unknown)))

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
          (throw (ex-info "Failed to start RustFS pool rebalance."
                          {:path path :status (:status resp) :body (:body resp)})))))))

(defn admin-json-request!
  "Issue a SigV4-authenticated Admin v3 request with an optional JSON payload
  and return {:status :body :headers :json}."
  [{:keys [payload headers] :as opts}]
  (let [has-payload? (some? payload)
        body (if has-payload? (json-encode payload) "")
        hdrs (cond-> (or headers {})
               has-payload? (assoc "Content-Type" "application/json"))
        resp (admin-request! (assoc opts :body body :headers hdrs))]
    (assoc resp :json (response-json resp))))

(defn pool-maintenance-status!
  "Fetch `GET /rustfs/admin/v3/pools/maintenance/status`."
  [opts]
  (admin-json-request! (assoc opts :method "GET" :path (:pool-maintenance-status paths))))

(defn enter-pool-maintenance!
  "Enter pool maintenance mode (`expand` or `decommission`) via
  `POST /rustfs/admin/v3/pools/maintenance/enter`."
  [{:keys [mode reason config-file-path] :or {mode "expand"} :as opts}]
  (let [payload (cond-> {"mode" (if (keyword? mode) (name mode) (str mode))}
                  reason (assoc "reason" reason)
                  config-file-path (assoc "configFilePath" config-file-path))]
    (admin-json-request! (assoc opts
                                :method "POST"
                                :path (:pool-maintenance-enter paths)
                                :payload payload))))

(defn exit-pool-maintenance!
  "Exit pool maintenance mode via `POST /rustfs/admin/v3/pools/maintenance/exit`
  with `apply` (`true` for live hot-reload cutover, `false` for clean abort)."
  [{:keys [apply? mode volumes-spec config-file-path timeout-ms]
    :or {apply? true timeout-ms 120000} :as opts}]
  (let [payload (cond-> {"apply" (boolean apply?)}
                  mode (assoc "mode" (if (keyword? mode) (name mode) (str mode)))
                  volumes-spec (assoc "volumesSpec" volumes-spec)
                  config-file-path (assoc "configFilePath" config-file-path))]
    (admin-json-request! (assoc opts
                                :method "POST"
                                :path (:pool-maintenance-exit paths)
                                :payload payload
                                :timeout-ms timeout-ms))))

(defn check-pool-config!
  "Validate candidate pool configuration via `POST /rustfs/admin/v3/pools/config/check`."
  [{:keys [mode volumes-spec config-file-path] :as opts}]
  (let [payload (cond-> {}
                  mode (assoc "mode" (if (keyword? mode) (name mode) (str mode)))
                  volumes-spec (assoc "volumesSpec" volumes-spec)
                  config-file-path (assoc "configFilePath" config-file-path))]
    (admin-json-request! (assoc opts
                                :method "POST"
                                :path (:pool-config-check paths)
                                :payload payload))))

(defn preflight-pool-reload!
  "Run live cluster preflight via `POST /rustfs/admin/v3/pools/preflight`."
  [{:keys [mode volumes-spec config-file-path timeout-ms]
    :or {timeout-ms 30000} :as opts}]
  (let [payload (cond-> {}
                  mode (assoc "mode" (if (keyword? mode) (name mode) (str mode)))
                  volumes-spec (assoc "volumesSpec" volumes-spec)
                  config-file-path (assoc "configFilePath" config-file-path))]
    (admin-json-request! (assoc opts
                                :method "POST"
                                :path (:pool-preflight paths)
                                :payload payload
                                :timeout-ms timeout-ms))))

(defn hot-reload-pools!
  "Trigger direct hot-reload via `POST /rustfs/admin/v3/pools/reload`."
  [{:keys [mode volumes-spec config-file-path require-maintenance? timeout-ms]
    :or {timeout-ms 120000} :as opts}]
  (let [payload (cond-> {}
                  mode (assoc "mode" (if (keyword? mode) (name mode) (str mode)))
                  volumes-spec (assoc "volumesSpec" volumes-spec)
                  config-file-path (assoc "configFilePath" config-file-path)
                  (some? require-maintenance?) (assoc "requireMaintenance" (boolean require-maintenance?)))]
    (admin-json-request! (assoc opts
                                :method "POST"
                                :path (:pool-reload paths)
                                :payload payload
                                :timeout-ms timeout-ms))))

(defn hot-reload-outcome
  "Parse structured zero-downtime hot-reload evidence from a decoded
  `maintenance/exit` or `pools/reload` response map."
  [document]
  (when (map? document)
    (let [peer-results (or (get document "peerResults") [])
          failed-peers (vec (remove #(true? (get % "success")) peer-results))
          prev-gen (get document "previousGeneration")
          new-gen (get document "newGeneration")]
      {:reloaded? (true? (get document "reloaded"))
       :aborted? (true? (get document "aborted"))
       :zero-downtime? (true? (get document "zeroDowntime"))
       :maintenance-exited? (true? (get document "maintenanceExited"))
       :previous-generation (when (number? prev-gen) (long prev-gen))
       :new-generation (when (number? new-gen) (long new-gen))
       :previous-pool-count (when-let [n (get document "previousPoolCount")] (long n))
       :new-pool-count (when-let [n (get document "newPoolCount")] (long n))
       :transition-kind (get document "transitionKind")
       :peer-count (count peer-results)
       :failed-peers failed-peers})))
