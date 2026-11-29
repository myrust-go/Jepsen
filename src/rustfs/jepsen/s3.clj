(ns rustfs.jepsen.s3
  "AWS SDK v2 path-style S3 client for RustFS Jepsen workloads.

  Carefully classifies S3 exceptions into:
    - :not-found     -> HTTP 404 (NoSuchKey / NoSuchBucket)
    - :precondition  -> HTTP 412 / 409 (If-Match / If-None-Match mismatch)
    - :definite-fail -> HTTP 400 / 403 / explicit pre-commit rejection
    - :indeterminate -> network timeouts, 500/503, connection resets (mapped to
                        Jepsen :info on writes so Knossos & Elle model ambiguous
                        commits accurately).

  Supports optional SSE parameterization (`:none`, `:sse-s3`, `:sse-c`, `:sse-kms`)
  across object write, read, head, multipart, and server-side copy operations."
  (:require [clojure.string :as str])
  (:import [java.net URI]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.time Duration]
           [java.util Base64]
           [software.amazon.awssdk.auth.credentials AwsBasicCredentials StaticCredentialsProvider]
           [software.amazon.awssdk.core.client.config ClientOverrideConfiguration]
           [software.amazon.awssdk.core.exception SdkClientException]
           [software.amazon.awssdk.core.sync RequestBody]
           [software.amazon.awssdk.http.apache ApacheHttpClient]
           [software.amazon.awssdk.regions Region]
           [software.amazon.awssdk.retries StandardRetryStrategy]
           [software.amazon.awssdk.retries.api RetryStrategy]
           [software.amazon.awssdk.services.s3 S3Client S3ClientBuilder S3Configuration]
           [software.amazon.awssdk.services.s3.model
            AbortMultipartUploadRequest
            BucketVersioningStatus
            CompleteMultipartUploadRequest
            CompletedMultipartUpload
            CompletedPart
            CopyObjectRequest
            CopyObjectRequest$Builder
            CreateBucketRequest
            CreateMultipartUploadRequest
            CreateMultipartUploadRequest$Builder
            DeleteObjectRequest
            DeleteObjectTaggingRequest
            GetObjectRequest
            GetObjectRequest$Builder
            GetObjectRetentionRequest
            GetObjectTaggingRequest
            HeadBucketRequest
            HeadObjectRequest
            HeadObjectRequest$Builder
            ListMultipartUploadsRequest
            ListObjectVersionsRequest
            ListObjectsV2Request
            MultipartUpload
            NoSuchKeyException
            ObjectLockLegalHold
            ObjectLockLegalHoldStatus
            ObjectLockRetention
            ObjectLockRetentionMode
            PutBucketVersioningRequest
            PutObjectLegalHoldRequest
            PutObjectRequest
            PutObjectRequest$Builder
            PutObjectRetentionRequest
            PutObjectTaggingRequest
            RestoreObjectRequest
            RestoreRequest
            S3Exception
            ServerSideEncryption
            Tag
            Tagging
            UploadPartRequest
            UploadPartRequest$Builder
            VersioningConfiguration]))

(defn- digest-hex
  [^MessageDigest md]
  (apply str (map #(format "%02x" (bit-and % 0xff)) (.digest md))))

(defn sha256-hex
  "Compute lowercase hex SHA-256 of bytes or UTF-8 string."
  [data]
  (let [bytes (if (bytes? data)
                data
                (.getBytes (str data) StandardCharsets/UTF_8))
        md (MessageDigest/getInstance "SHA-256")]
    (.update md ^bytes bytes)
    (digest-hex md)))

(defn sha256-hex-chunks
  "SHA-256 of `chunks` concatenated, without allocating the concatenation."
  [chunks]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (doseq [^bytes chunk chunks]
      (.update md chunk))
    (digest-hex md)))

(defn- base64-encode
  ^String [^bytes bs]
  (.encodeToString (Base64/getEncoder) bs))

(defn- md5-base64
  ^String [^bytes bs]
  (let [md (MessageDigest/getInstance "MD5")]
    (.update md bs)
    (base64-encode (.digest md))))

(def supported-sse-modes
  #{:none :sse-s3 :sse-c :sse-kms})

(defn derive-ssec-material
  "Derive deterministic 32-byte AES-256 customer key material (`:key-b64` and `:md5-b64`)
  from `seed-label` at runtime so no static customer key literal lives in source."
  [seed-label]
  (let [md (MessageDigest/getInstance "SHA-256")
        _ (.update md (.getBytes (str "rustfs-jepsen-ssec:" (or seed-label "default"))
                                 StandardCharsets/UTF_8))
        raw (.digest md)]
    {:algorithm "AES256"
     :key-bytes raw
     :key-b64 (base64-encode raw)
     :md5-b64 (md5-base64 raw)}))

(defn sse-spec
  "Normalize encryption CLI/test options into a canonical SSE descriptor map
  `{:mode :none|:sse-s3|:sse-c|:sse-kms, :kms-key-id ..., :ssec {...}}`."
  [opts]
  (let [raw-mode (:sse-mode opts :none)
        kms-id (some-> (:kms-key-id opts) str str/trim not-empty)
        mode (cond
               (and (= :none raw-mode) kms-id) :sse-kms
               (keyword? raw-mode) raw-mode
               (string? raw-mode) (keyword (str/lower-case (str/trim raw-mode)))
               :else :none)]
    (when-not (contains? supported-sse-modes mode)
      (throw (ex-info "Unsupported S3 SSE mode."
                      {:sse-mode raw-mode :supported supported-sse-modes})))
    (cond-> {:mode mode}
      (= mode :sse-kms)
      (assoc :kms-key-id kms-id)

      (= mode :sse-c)
      (assoc :ssec (derive-ssec-material (:ssec-seed opts "jepsen-cluster-ssec-v1"))))))

(defn- apply-put-sse!
  [^PutObjectRequest$Builder b sse]
  (when-let [mode (:mode sse)]
    (case mode
      :none nil
      :sse-s3 (.serverSideEncryption b ServerSideEncryption/AES256)
      :sse-kms (do (.serverSideEncryption b ServerSideEncryption/AWS_KMS)
                   (when-let [kid (:kms-key-id sse)]
                     (.ssekmsKeyId b ^String kid)))
      :sse-c (let [{:keys [algorithm key-b64 md5-b64]} (:ssec sse)]
               (.sseCustomerAlgorithm b ^String algorithm)
               (.sseCustomerKey b ^String key-b64)
               (.sseCustomerKeyMD5 b ^String md5-b64))))
  b)

(defn- apply-create-mpu-sse!
  [^CreateMultipartUploadRequest$Builder b sse]
  (when-let [mode (:mode sse)]
    (case mode
      :none nil
      :sse-s3 (.serverSideEncryption b ServerSideEncryption/AES256)
      :sse-kms (do (.serverSideEncryption b ServerSideEncryption/AWS_KMS)
                   (when-let [kid (:kms-key-id sse)]
                     (.ssekmsKeyId b ^String kid)))
      :sse-c (let [{:keys [algorithm key-b64 md5-b64]} (:ssec sse)]
               (.sseCustomerAlgorithm b ^String algorithm)
               (.sseCustomerKey b ^String key-b64)
               (.sseCustomerKeyMD5 b ^String md5-b64))))
  b)

(defn- apply-upload-part-sse!
  [^UploadPartRequest$Builder b sse]
  (when (= :sse-c (:mode sse))
    (let [{:keys [algorithm key-b64 md5-b64]} (:ssec sse)]
      (.sseCustomerAlgorithm b ^String algorithm)
      (.sseCustomerKey b ^String key-b64)
      (.sseCustomerKeyMD5 b ^String md5-b64)))
  b)

(defn- apply-get-sse!
  [^GetObjectRequest$Builder b sse]
  (when (= :sse-c (:mode sse))
    (let [{:keys [algorithm key-b64 md5-b64]} (:ssec sse)]
      (.sseCustomerAlgorithm b ^String algorithm)
      (.sseCustomerKey b ^String key-b64)
      (.sseCustomerKeyMD5 b ^String md5-b64)))
  b)

(defn- apply-head-sse!
  [^HeadObjectRequest$Builder b sse]
  (when (= :sse-c (:mode sse))
    (let [{:keys [algorithm key-b64 md5-b64]} (:ssec sse)]
      (.sseCustomerAlgorithm b ^String algorithm)
      (.sseCustomerKey b ^String key-b64)
      (.sseCustomerKeyMD5 b ^String md5-b64)))
  b)

(defn- apply-copy-sse!
  [^CopyObjectRequest$Builder b sse src-sse]
  (let [eff-src (or src-sse sse)]
    (when (= :sse-c (:mode eff-src))
      (let [{:keys [algorithm key-b64 md5-b64]} (:ssec eff-src)]
        (.copySourceSSECustomerAlgorithm b ^String algorithm)
        (.copySourceSSECustomerKey b ^String key-b64)
        (.copySourceSSECustomerKeyMD5 b ^String md5-b64)))
    (when-let [mode (:mode sse)]
      (case mode
        :none nil
        :sse-s3 (.serverSideEncryption b ServerSideEncryption/AES256)
        :sse-kms (do (.serverSideEncryption b ServerSideEncryption/AWS_KMS)
                     (when-let [kid (:kms-key-id sse)]
                       (.ssekmsKeyId b ^String kid)))
        :sse-c (let [{:keys [algorithm key-b64 md5-b64]} (:ssec sse)]
                 (.sseCustomerAlgorithm b ^String algorithm)
                 (.sseCustomerKey b ^String key-b64)
                 (.sseCustomerKeyMD5 b ^String md5-b64)))))
  b)

(def s3-min-part-size
  "S3 minimum size of every non-final UploadPart. RustFS enforces the same 5 MiB floor."
  (* 5 1024 1024))

(defn multipart-part-bytes
  "Exactly `size` bytes for multipart part `part-number`, seeded by `seed`.
  The prefix is written inside the buffer so a 5 MiB part stays 5 MiB."
  ^bytes [seed part-number size]
  (let [size (int size)
        prefix (.getBytes (format "P%d-%016d-" (long part-number) (long seed))
                          StandardCharsets/UTF_8)
        out (byte-array size)
        fill (unchecked-byte (+ 0x41 (mod (+ (long seed) (long part-number)) 26)))
        prefix-len (min (alength prefix) size)]
    (System/arraycopy prefix 0 out 0 prefix-len)
    (java.util.Arrays/fill out prefix-len size fill)
    out))

(defn normalize-etag
  "Strip optional surrounding double quotes from an S3 ETag header."
  [etag]
  (when etag
    (-> etag str/trim (str/replace #"^\"|\"$" ""))))

(defn classify-http-status
  "Classify an S3 HTTP status code and error code into a Jepsen outcome class.
  Returns one of :not-found, :precondition, :definite-fail, or :indeterminate.

  501 NotImplemented is a definite rejection: RustFS returns it for unsupported
  conditional forms (for example If-None-Match with an ETag instead of `*`),
  and the write is not applied. 500/503 remain indeterminate because the
  server may have committed before failing the response."
  [status error-code]
  (cond
    (or (= status 404)
        (= error-code "NoSuchKey")
        (= error-code "NoSuchBucket")
        (= error-code "NoSuchVersion")
        (= error-code "NoSuchUpload"))
    :not-found

    (or (= status 412)
        (= status 409)
        (= error-code "PreconditionFailed")
        (= error-code "ConditionalRequestConflict"))
    :precondition

    ;; 501 is 5xx but the S3 API uses it for an explicit, pre-commit rejection.
    (or (= status 501)
        (= error-code "NotImplemented")
        (= error-code "MethodNotAllowed")
        (and status (<= 400 status 499) (not= status 408) (not= status 429)))
    :definite-fail

    :else
    :indeterminate))

(defn classify-exception
  "Classify a thrown AWS SDK / Java I/O exception for Jepsen :fail vs :info."
  [^Throwable e]
  (cond
    (instance? NoSuchKeyException e)
    {:class :not-found :status 404 :code "NoSuchKey" :message (.getMessage e)}

    (instance? S3Exception e)
    (let [^S3Exception s3e e
          status (.statusCode s3e)
          code (some-> (.awsErrorDetails s3e) (.errorCode))
          cls (classify-http-status status code)]
      {:class cls
       :status status
       :code code
       :message (.getMessage s3e)})

    (instance? SdkClientException e)
    {:class :indeterminate :status nil :code "SdkClientException" :message (.getMessage e)}

    :else
    {:class :indeterminate
     :status nil
     :code (.getSimpleName (class e))
     :message (.getMessage e)}))

(defn make-client
  "Build a path-style S3 client that records the outcome of one request attempt."
  [{:keys [endpoint access-key secret-key region timeout-ms]
    :or {region "us-east-1" timeout-ms 5000}}]
  (let [timeout (Duration/ofMillis timeout-ms)
        ;; The Apache transport also disables HTTP-level retries. HttpURLConnection
        ;; can replay a request when the connection closes before response headers.
        http-client (-> (ApacheHttpClient/builder)
                        (.connectionTimeout timeout)
                        (.socketTimeout timeout)
                        (.connectionAcquisitionTimeout timeout))
        ;; A successful mutation followed by a lost response must stay indeterminate
        ;; even when retrying it would result in a definite rejection.
        retry-strategy (-> (StandardRetryStrategy/builder) (.maxAttempts 1) (.build))
        client-config (-> (ClientOverrideConfiguration/builder)
                          (.retryStrategy ^RetryStrategy retry-strategy)
                          (.build))
        creds (StaticCredentialsProvider/create
               (AwsBasicCredentials/create access-key secret-key))
        s3-cfg (-> (S3Configuration/builder)
                   (.pathStyleAccessEnabled true)
                   (.chunkedEncodingEnabled false)
                   (.build))
        ^S3ClientBuilder builder (S3Client/builder)]
    (.endpointOverride builder (URI/create endpoint))
    (.region builder (Region/of region))
    (.credentialsProvider builder creds)
    (.serviceConfiguration builder ^S3Configuration s3-cfg)
    (.overrideConfiguration builder ^ClientOverrideConfiguration client-config)
    (.httpClientBuilder builder http-client)
    (.build builder)))

(defn close-client!
  [^S3Client client]
  (when client
    (try (.close client) (catch Throwable _))))

(defn check-reachable!
  "Lightweight S3 API liveness check using HeadBucket (never paginates objects).
  Returns true when the server answers 200 OK or 404 NoSuchBucket."
  [^S3Client client bucket]
  (try
    (.headBucket client (-> (HeadBucketRequest/builder)
                            (.bucket (or bucket "jepsen"))
                            (.build)))
    true
    (catch Throwable e
      (= :not-found (:class (classify-exception e))))))

(defn ensure-bucket!
  "Idempotently create `bucket` and optionally enable S3 versioning or Object Lock."
  [^S3Client client bucket & {:keys [versioned? object-lock?]
                              :or {versioned? false object-lock? false}}]
  (try
    (.headBucket client (-> (HeadBucketRequest/builder) (.bucket bucket) (.build)))
    (catch S3Exception _
      (try
        (let [cb (-> (CreateBucketRequest/builder) (.bucket bucket))
              _ (when object-lock? (.objectLockEnabledForBucket cb true))]
          (.createBucket client (.build cb)))
        (catch S3Exception e
          (let [code (some-> (.awsErrorDetails e) (.errorCode))]
            (when-not (contains? #{"BucketAlreadyOwnedByYou" "BucketAlreadyExists"} code)
              (throw e)))))))
  (when (and versioned? (not object-lock?))
    (.putBucketVersioning
     client
     (-> (PutBucketVersioningRequest/builder)
         (.bucket bucket)
         (.versioningConfiguration
          (-> (VersioningConfiguration/builder)
              (.status BucketVersioningStatus/ENABLED)
              (.build)))
         (.build))))
  :ok)

(defn put-object!
  "Put UTF-8 string or byte-array `body` at `bucket`/`key` with optional
  `if-match`, `if-none-match`, and `sse` encryption descriptor."
  [^S3Client client bucket key body & {:keys [if-match if-none-match sse]}]
  (let [bytes (if (bytes? body)
                body
                (.getBytes (str body) StandardCharsets/UTF_8))
        b (-> (PutObjectRequest/builder)
              (.bucket bucket)
              (.key key))
        _ (when if-match (.ifMatch b if-match))
        _ (when if-none-match (.ifNoneMatch b if-none-match))
        _ (when sse (apply-put-sse! b sse))
        resp (.putObject client (.build b) (RequestBody/fromBytes bytes))]
    {:etag (normalize-etag (.eTag resp))
     :version-id (.versionId resp)
     :sse (.serverSideEncryptionAsString resp)
     :ssec-algorithm (.sseCustomerAlgorithm resp)
     :sha256 (sha256-hex bytes)}))

(defn get-object!
  "Read object at `bucket`/`key` (optionally specific `version-id` and `sse`).
  Returns {:body string :bytes byte-array :etag str :version-id str :sha256 str}."
  [^S3Client client bucket key & {:keys [version-id sse]}]
  (let [b (-> (GetObjectRequest/builder)
              (.bucket bucket)
              (.key key))
        _ (when version-id (.versionId b version-id))
        _ (when sse (apply-get-sse! b sse))
        resp-bytes (.getObjectAsBytes client (.build b))
        raw (.asByteArray resp-bytes)
        resp (.response resp-bytes)]
    {:body (String. raw StandardCharsets/UTF_8)
     :bytes raw
     :etag (normalize-etag (.eTag resp))
     :version-id (.versionId resp)
     :sse (.serverSideEncryptionAsString resp)
     :ssec-algorithm (.sseCustomerAlgorithm resp)
     :sha256 (sha256-hex raw)}))

(defn delete-object!
  "Delete `bucket`/`key` (optionally specific `version-id`)."
  [^S3Client client bucket key & {:keys [version-id]}]
  (let [b (-> (DeleteObjectRequest/builder)
              (.bucket bucket)
              (.key key))
        _ (when version-id (.versionId b version-id))
        resp (.deleteObject client (.build b))]
    {:version-id (.versionId resp)
     :delete-marker? (boolean (.deleteMarker resp))}))

(defn list-objects!
  "List all keys in `bucket` (optional `prefix`) using paginated ListObjectsV2."
  [^S3Client client bucket & {:keys [prefix]}]
  (loop [token nil
         seen-tokens #{}
         acc []]
    (let [b (-> (ListObjectsV2Request/builder)
                (.bucket bucket))
          _ (when prefix (.prefix b prefix))
          _ (when token (.continuationToken b token))
          resp (.listObjectsV2 client (.build b))
          page (mapv (fn [obj]
                       {:key (.key obj)
                        :size (.size obj)
                        :etag (normalize-etag (.eTag obj))})
                     (.contents resp))
          acc' (into acc page)]
      (if (.isTruncated resp)
        (let [next-token (.nextContinuationToken resp)]
          (when (or (str/blank? next-token) (contains? seen-tokens next-token))
            (throw (ex-info "ListObjectsV2 returned a missing or repeated continuation token."
                            {:bucket bucket :prefix prefix :listed (count acc')})))
          (recur next-token (conj seen-tokens next-token) acc'))
        acc'))))

(defn- version-entry
  [v]
  {:key (.key v)
   :version-id (.versionId v)
   :latest? (boolean (.isLatest v))
   :etag (normalize-etag (.eTag v))})

(defn- delete-marker-entry
  [dm]
  {:key (.key dm)
   :version-id (.versionId dm)
   :latest? (boolean (.isLatest dm))})

(defn list-versions!
  "List every object version and delete marker in `bucket` (optional `prefix`)."
  [^S3Client client bucket & {:keys [prefix]}]
  (loop [key-marker nil
         version-marker nil
         seen-markers #{}
         versions []
         delete-markers []]
    (let [b (-> (ListObjectVersionsRequest/builder)
                (.bucket bucket)
                (.maxKeys (int 1000)))
          _ (when prefix (.prefix b prefix))
          _ (when key-marker (.keyMarker b key-marker))
          _ (when version-marker (.versionIdMarker b version-marker))
          resp (.listObjectVersions client (.build b))
          versions' (into versions (mapv version-entry (.versions resp)))
          markers' (into delete-markers (mapv delete-marker-entry (.deleteMarkers resp)))]
      (if (.isTruncated resp)
        (let [next-key (.nextKeyMarker resp)
              next-version (.nextVersionIdMarker resp)
              next-marker [next-key next-version]]
          (when (or (str/blank? next-key) (contains? seen-markers next-marker))
            (throw (ex-info "ListObjectVersions returned a missing or repeated marker."
                            {:bucket bucket :prefix prefix
                             :listed (+ (count versions') (count markers'))})))
          (recur next-key next-version (conj seen-markers next-marker) versions' markers'))
        {:versions versions'
         :delete-markers markers'}))))

(defn create-multipart!
  "Initiate a multipart upload for `bucket`/`key` with optional `sse` descriptor."
  [^S3Client client bucket key & {:keys [sse]}]
  (let [b (-> (CreateMultipartUploadRequest/builder)
              (.bucket bucket)
              (.key key))
        _ (when sse (apply-create-mpu-sse! b sse))
        resp (.createMultipartUpload client (.build b))]
    (.uploadId resp)))

(defn upload-part!
  "Upload part `part-number` for `upload-id` with optional `sse` (SSE-C) descriptor."
  [^S3Client client bucket key upload-id part-number ^bytes data & {:keys [sse]}]
  (let [b (-> (UploadPartRequest/builder)
              (.bucket bucket)
              (.key key)
              (.uploadId upload-id)
              (.partNumber (int part-number)))
        _ (when sse (apply-upload-part-sse! b sse))
        resp (.uploadPart client (.build b) (RequestBody/fromBytes data))]
    {:part-number part-number
     :etag (.eTag resp)}))

(defn complete-multipart!
  [^S3Client client bucket key upload-id parts]
  (let [completed-parts (mapv (fn [{:keys [part-number etag]}]
                                (-> (CompletedPart/builder)
                                    (.partNumber (int part-number))
                                    (.eTag etag)
                                    (.build)))
                              (sort-by :part-number parts))
        resp (.completeMultipartUpload
              client
              (-> (CompleteMultipartUploadRequest/builder)
                  (.bucket bucket)
                  (.key key)
                  (.uploadId upload-id)
                  (.multipartUpload
                   (-> (CompletedMultipartUpload/builder)
                       (.parts completed-parts)
                       (.build)))
                  (.build)))]
    {:etag (normalize-etag (.eTag resp))
     :version-id (.versionId resp)}))

(defn abort-multipart!
  [^S3Client client bucket key upload-id]
  (.abortMultipartUpload
   client
   (-> (AbortMultipartUploadRequest/builder)
       (.bucket bucket)
       (.key key)
       (.uploadId upload-id)
       (.build)))
  :aborted)

(defn list-multipart-uploads!
  "List all in-progress multipart uploads in `bucket` (optional `prefix`) using
  paginated `ListMultipartUploads`."
  [^S3Client client bucket & {:keys [prefix]}]
  (loop [key-marker nil
         upload-marker nil
         seen-markers #{}
         acc []]
    (let [b (-> (ListMultipartUploadsRequest/builder)
                (.bucket bucket)
                (.maxUploads (int 1000)))
          _ (when prefix (.prefix b prefix))
          _ (when key-marker (.keyMarker b key-marker))
          _ (when upload-marker (.uploadIdMarker b upload-marker))
          resp (.listMultipartUploads client (.build b))
          page (mapv (fn [^MultipartUpload u]
                       {:key (.key u)
                        :upload-id (.uploadId u)})
                     (.uploads resp))
          acc' (into acc page)]
      (if (.isTruncated resp)
        (let [next-key (.nextKeyMarker resp)
              next-upload (.nextUploadIdMarker resp)
              next-marker [next-key next-upload]]
          (when (or (str/blank? next-key) (contains? seen-markers next-marker))
            (throw (ex-info "ListMultipartUploads returned a missing or repeated marker."
                            {:bucket bucket :prefix prefix :listed (count acc')})))
          (recur next-key next-upload (conj seen-markers next-marker) acc'))
        acc'))))

(defn head-object!
  "HEAD an object returning metadata, storage class, SSE, replication & restore headers."
  [^S3Client client bucket key & {:keys [version-id sse]}]
  (let [b (-> (HeadObjectRequest/builder) (.bucket bucket) (.key key))
        _ (when version-id (.versionId b version-id))
        _ (when sse (apply-head-sse! b sse))
        resp (.headObject client (.build b))]
    {:etag (normalize-etag (.eTag resp))
     :version-id (.versionId resp)
     :content-length (.contentLength resp)
     :storage-class (.storageClassAsString resp)
     :replication-status (.replicationStatusAsString resp)
     :sse (.serverSideEncryptionAsString resp)
     :ssec-algorithm (.sseCustomerAlgorithm resp)
     :restore (.restore resp)
     :last-modified (some-> (.lastModified resp) (.toEpochMilli))}))

(defn copy-object!
  "Server-side CopyObject from `src-bucket/src-key` to `dst-bucket/dst-key`
  with optional destination `sse` and source `src-sse` descriptors."
  [^S3Client client src-bucket src-key dst-bucket dst-key & {:keys [sse src-sse]}]
  (let [b (-> (CopyObjectRequest/builder)
              (.sourceBucket src-bucket)
              (.sourceKey src-key)
              (.destinationBucket dst-bucket)
              (.destinationKey dst-key))
        _ (when (or sse src-sse) (apply-copy-sse! b sse src-sse))
        resp (.copyObject client (.build b))]
    {:etag (some-> (.copyObjectResult resp) (.eTag) normalize-etag)
     :version-id (.versionId resp)}))

(defn put-object-retention!
  "Apply WORM Object Lock retention (`:compliance` or `:governance`) until `retain-until-instant`."
  [^S3Client client bucket key mode retain-until-instant & {:keys [version-id bypass-governance?]}]
  (let [sdk-mode (if (= mode :compliance)
                   ObjectLockRetentionMode/COMPLIANCE
                   ObjectLockRetentionMode/GOVERNANCE)
        b (-> (PutObjectRetentionRequest/builder)
              (.bucket bucket)
              (.key key)
              (.retention (-> (ObjectLockRetention/builder)
                              (.mode sdk-mode)
                              (.retainUntilDate retain-until-instant)
                              (.build))))
        _ (when version-id (.versionId b version-id))
        _ (when bypass-governance? (.bypassGovernanceRetention b true))]
    (.putObjectRetention client (.build b))
    :ok))

(defn put-object-legal-hold!
  "Toggle S3 Object Lock Legal Hold (`true` -> ON, `false` -> OFF)."
  [^S3Client client bucket key on? & {:keys [version-id]}]
  (let [b (-> (PutObjectLegalHoldRequest/builder)
              (.bucket bucket)
              (.key key)
              (.legalHold (-> (ObjectLockLegalHold/builder)
                              (.status (if on?
                                         ObjectLockLegalHoldStatus/ON
                                         ObjectLockLegalHoldStatus/OFF))
                              (.build))))
        _ (when version-id (.versionId b version-id))]
    (.putObjectLegalHold client (.build b))
    :ok))

(defn delete-object-with-bypass!
  "Delete an object version optionally passing `x-amz-bypass-governance-retention`."
  [^S3Client client bucket key & {:keys [version-id bypass-governance?]}]
  (let [b (-> (DeleteObjectRequest/builder) (.bucket bucket) (.key key))
        _ (when version-id (.versionId b version-id))
        _ (when bypass-governance? (.bypassGovernanceRetention b true))
        resp (.deleteObject client (.build b))]
    {:version-id (.versionId resp)
     :delete-marker? (boolean (.deleteMarker resp))}))

(defn put-object-tagging!
  "Set S3 tags map (`{\"env\" \"ephemeral\"}`) on an object."
  [^S3Client client bucket key tags-map & {:keys [version-id]}]
  (let [tag-objs (mapv (fn [[k v]]
                         (-> (Tag/builder) (.key (str k)) (.value (str v)) (.build)))
                       tags-map)
        b (-> (PutObjectTaggingRequest/builder)
              (.bucket bucket)
              (.key key)
              (.tagging (-> (Tagging/builder) (.tagSet tag-objs) (.build))))
        _ (when version-id (.versionId b version-id))]
    (.putObjectTagging client (.build b))
    :ok))

(defn delete-object-tagging!
  [^S3Client client bucket key & {:keys [version-id]}]
  (let [b (-> (DeleteObjectTaggingRequest/builder) (.bucket bucket) (.key key))
        _ (when version-id (.versionId b version-id))]
    (.deleteObjectTagging client (.build b))
    :ok))

(defn get-object-tagging!
  [^S3Client client bucket key & {:keys [version-id]}]
  (let [b (-> (GetObjectTaggingRequest/builder) (.bucket bucket) (.key key))
        _ (when version-id (.versionId b version-id))
        resp (.getObjectTagging client (.build b))]
    (into {} (map (fn [^Tag t] [(.key t) (.value t)]) (.tagSet resp)))))

(defn restore-object!
  "Initiate S3 RestoreObject for an archived/tiered object for `days` days."
  [^S3Client client bucket key days & {:keys [version-id]}]
  (let [b (-> (RestoreObjectRequest/builder)
              (.bucket bucket)
              (.key key)
              (.restoreRequest (-> (RestoreRequest/builder)
                                   (.days (int days))
                                   (.build))))
        _ (when version-id (.versionId b version-id))]
    (.restoreObject client (.build b))
    :ok))
