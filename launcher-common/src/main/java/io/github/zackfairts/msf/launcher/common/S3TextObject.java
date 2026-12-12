package io.github.zackfairts.msf.launcher.common;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Optional;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * A UTF-8 text object in S3 (a pipeline YAML or a SQL script), addressed by the runtime
 * properties {@code bucket}, {@code key} and optionally {@code versionId} and {@code region}.
 */
public final class S3TextObject {
    public static final String BUCKET = "bucket";
    public static final String KEY = "key";
    public static final String VERSION_ID = "versionId";
    public static final String REGION = "region";

    private final String bucket;
    private final String key;
    private final String versionId;
    private final String region;
    private String readDescription;

    /** Job definitions are small text files; anything larger is a wrong key. */
    static final long MAX_BYTES = 8L * 1024 * 1024;

    private S3TextObject(String bucket, String key, String versionId, String region) {
        this.bucket = bucket;
        this.key = key;
        this.versionId = versionId;
        this.region = region;
    }

    public static S3TextObject from(PropertyGroup group) {
        return new S3TextObject(
                group.required(BUCKET),
                group.required(KEY),
                group.optional(VERSION_ID).orElse(null),
                group.optional(REGION).orElse(null));
    }

    public Optional<String> region() {
        return Optional.ofNullable(region);
    }

    public String uri() {
        return "s3://" + bucket + "/" + key + (versionId == null ? "" : "?versionId=" + versionId);
    }

    /** True when the runtime properties pin an object version. */
    public boolean versionPinned() {
        return versionId != null;
    }

    /**
     * What the last {@link #read} returned: URI, the version S3 served, ETag, size and SHA-256 of
     * the content before placeholder substitution. Logged at start-up so that every run of the
     * application can be tied to an exact definition.
     */
    public String readDescription() {
        return readDescription == null ? uri() : readDescription;
    }

    /** Reads the object with a short-lived client. */
    public String read() {
        S3Client client;
        try {
            S3ClientBuilder builder = S3Client.builder().httpClientBuilder(UrlConnectionHttpClient.builder());
            region().map(Region::of).ifPresent(builder::region);
            client = builder.build();
        } catch (RuntimeException e) { // no region can be determined, or the region property is not usable
            throw new IllegalStateException(
                    "Cannot create an S3 client to read job definition " + uri() + ": " + e.getMessage(), e);
        }
        try (client) {
            return read(client);
        }
    }

    public String read(S3Client client) {
        GetObjectRequest.Builder request = GetObjectRequest.builder().bucket(bucket).key(key);
        if (versionId != null) {
            request.versionId(versionId);
        }
        byte[] bytes;
        GetObjectResponse response;
        try (ResponseInputStream<GetObjectResponse> in = client.getObject(request.build())) {
            response = in.response();
            if (response.contentLength() != null && response.contentLength() > MAX_BYTES) {
                throw new IllegalArgumentException(
                        "Job definition " + uri() + " is " + response.contentLength()
                                + " bytes. A pipeline YAML or SQL script is expected; check the key.");
            }
            bytes = in.readNBytes((int) MAX_BYTES + 1); // the header can be absent, so the cap is also enforced here
            if (bytes.length > MAX_BYTES) {
                throw new IllegalArgumentException(
                        "Job definition " + uri() + " is larger than " + MAX_BYTES
                                + " bytes. A pipeline YAML or SQL script is expected; check the key.");
            }
        } catch (NoSuchKeyException e) {
            throw new IllegalArgumentException("Job definition not found: " + uri(), e);
        } catch (S3Exception e) {
            String hint = "";
            if (e.statusCode() == 403) {
                hint = " The application role needs s3:GetObject"
                        + (versionId == null ? "" : " and s3:GetObjectVersion")
                        + " on this object. S3 also answers 403 for an object or version that does not exist when"
                        + " the role has no s3:ListBucket permission, so check the key"
                        + (versionId == null ? "" : " and versionId") + " first.";
            }
            throw new IllegalStateException("Cannot read job definition " + uri() + ": " + e.getMessage() + hint, e);
        } catch (IOException | SdkException e) { // network failure, missing credentials or region
            throw new IllegalStateException("Cannot read job definition " + uri() + ": " + e.getMessage(), e);
        }
        String text = decode(bytes);
        readDescription = uri()
                + " (served version " + (response.versionId() == null ? "none, bucket not versioned" : response.versionId())
                + ", etag " + response.eTag() + ", " + bytes.length + " bytes, sha256 " + sha256(bytes) + ")";
        if (text.startsWith("\uFEFF")) {
            text = text.substring(1);
        }
        if (text.trim().isEmpty()) {
            throw new IllegalArgumentException("Job definition is empty: " + uri());
        }
        return text;
    }

    /** Strict UTF-8: a file saved in another encoding is reported, not turned into garbage. */
    private String decode(byte[] bytes) {
        try {
            String text = StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
            if (text.indexOf('\0') >= 0) { // UTF-16 text made of ASCII characters decodes as UTF-8 with NULs
                throw new CharacterCodingException();
            }
            return text;
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(
                    "Job definition " + uri() + " is not valid UTF-8 text. Save the file as UTF-8 (files"
                            + " edited on Windows are often GBK or UTF-16) and upload it again.");
        }
    }

    private static String sha256(byte[] bytes) {
        try {
            StringBuilder hex = new StringBuilder();
            for (byte b : MessageDigest.getInstance("SHA-256").digest(bytes)) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
