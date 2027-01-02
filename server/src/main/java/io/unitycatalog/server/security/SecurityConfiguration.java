package io.unitycatalog.server.security;

import com.auth0.jwt.algorithms.Algorithm;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.InvalidKeyException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.SignatureException;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.SneakyThrows;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The RSA key pair the server signs and checks its own tokens with.
 *
 * <p>If {@code server.token-signing-private-key-file} is set, it must name an unencrypted PEM
 * private key (PKCS #8 or PKCS #1) or a PKCS #8 DER private key. The key must contain CRT fields.
 * The public key is derived from it once, when the configuration is loaded. Leaving the setting
 * unset is deprecated: the server then uses {@code private_key.der} in the UC configuration folder.
 * It derives the public key and publishes a compatibility {@code public_key.der} on a best-effort
 * basis. For older private keys without CRT fields, it reads and verifies the matching {@code
 * public_key.der}.
 */
public class SecurityConfiguration {

  private static final Logger log = LoggerFactory.getLogger(SecurityConfiguration.class);

  // The probe checks RS512 support and verifies a non-CRT key against its companion public key.
  private static final String KEY_PAIR_CHECK_SIGNATURE_ALGORITHM = "SHA512withRSA";
  private static final byte[] KEY_PAIR_CHECK_PROBE =
      "unitycatalog-key-pair-check".getBytes(StandardCharsets.US_ASCII);

  // DER AlgorithmIdentifier for rsaEncryption (OID 1.2.840.113549.1.1.1) with NULL parameters.
  private static final byte[] RSA_ALGORITHM_IDENTIFIER = {
    0x30,
    0x0d,
    0x06,
    0x09,
    0x2a,
    (byte) 0x86,
    0x48,
    (byte) 0x86,
    (byte) 0xf7,
    0x0d,
    0x01,
    0x01,
    0x01,
    0x05,
    0x00
  };

  private static final Pattern PEM_BLOCK =
      Pattern.compile("-----BEGIN ([A-Z ]+)-----(.*?)-----END \\1-----", Pattern.DOTALL);

  private final RSAPrivateKey privateKey;
  private final RSAPublicKey publicKey;

  /** The file the private key was read from. */
  @Getter private final Path privateKeyFile;

  /**
   * Uses the private key in the configuration folder, generating it if missing. For CRT keys, the
   * matching {@code public_key.der} is created; a stale public key is replaced when a private key
   * is generated. A non-CRT private key requires its matching public key file. A dangling {@code
   * private_key.der} symlink fails startup; no key is generated. Generating a key requires a
   * hard-link operation; failure stops startup with the underlying error and a pointer to {@code
   * server.token-signing-private-key-file}.
   */
  @SneakyThrows
  public SecurityConfiguration(Path configurationFolder) {
    privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    requireNotDirectory(publicKeyFile);
    boolean generatedPrivateKey = initializeIfMissing(privateKeyFile);
    privateKey = readPrivateKey(privateKeyFile);
    byte[] signedProbe = signProbe(privateKey, privateKeyFile);
    Optional<RSAPublicKey> derivedPublicKey = publicKeyOf(privateKey);
    if (derivedPublicKey.isPresent()) {
      publicKey = derivedPublicKey.get();
      if (generatedPrivateKey) {
        writeReplacementPublicKey(publicKeyFile, publicKey);
      } else {
        writePublicKeyIfMissing(publicKeyFile, publicKey);
      }
    } else {
      if (Files.notExists(publicKeyFile)) {
        throw new IllegalStateException(
            "The private key in "
                + privateKeyFile.toAbsolutePath()
                + " has no public exponent; a matching public key is required at "
                + publicKeyFile.toAbsolutePath());
      }
      publicKey = readPublicKey(publicKeyFile);
      verifyKeyPair(signedProbe, publicKey, privateKeyFile, publicKeyFile);
    }
  }

  private SecurityConfiguration(
      Path privateKeyFile, RSAPrivateKey privateKey, RSAPublicKey publicKey) {
    this.privateKeyFile = privateKeyFile;
    this.privateKey = privateKey;
    this.publicKey = publicKey;
  }

  /**
   * Uses the private key file in the settings, or else the private key in the configuration folder,
   * generating the folder key if it is missing. A configured key file must exist and contain CRT
   * fields; a non-CRT folder key requires its matching {@code public_key.der}.
   */
  public static SecurityConfiguration load(
      ServerProperties serverProperties, Path configurationFolder) {
    SecurityConfiguration configured = fromSettings(serverProperties);
    if (configured != null) {
      return configured;
    }
    // Without authorization no request checks the server's own tokens, so the key does not matter.
    if (serverProperties.isAuthorizationEnabled()) {
      log.warn(
          "{} is not set, so tokens are signed with a key the server keeps in {}. This is"
              + " deprecated; set it to your own private key file.",
          Property.TOKEN_SIGNING_PRIVATE_KEY_FILE.getKey(),
          configurationFolder);
    }
    return new SecurityConfiguration(configurationFolder);
  }

  /** Like {@link #load}, but never generates a key: a missing key is an error. */
  static SecurityConfiguration loadExisting(
      ServerProperties serverProperties, Path configurationFolder) {
    SecurityConfiguration configured = fromSettings(serverProperties);
    return configured != null
        ? configured
        : fromPrivateKeyFile(configurationFolder.resolve("private_key.der"));
  }

  // Returns null when the key file is not set.
  private static SecurityConfiguration fromSettings(ServerProperties serverProperties) {
    String privateKeyFile = serverProperties.get(Property.TOKEN_SIGNING_PRIVATE_KEY_FILE);
    if (privateKeyFile == null || privateKeyFile.isBlank()) {
      return null;
    }
    return fromPrivateKeyFile(Path.of(privateKeyFile));
  }

  /** Uses the given private key file and the public key derived from it. Nothing is written. */
  private static SecurityConfiguration fromPrivateKeyFile(Path privateKeyFile) {
    requireFile(privateKeyFile);
    RSAPrivateKey privateKey = readPrivateKey(privateKeyFile);
    signProbe(privateKey, privateKeyFile);
    RSAPublicKey publicKey =
        publicKeyOf(privateKey)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "The key in "
                            + privateKeyFile.toAbsolutePath()
                            + " has no public exponent; create it with `openssl genrsa`"));
    return new SecurityConfiguration(privateKeyFile, privateKey, publicKey);
  }

  // A file that exists but cannot be read is reported by the read, with the real cause.
  private static void requireFile(Path file) {
    // JDK 25 reports a file under a non-directory parent as missing, and other JDKs report an
    // I/O error, so check the nearest existing ancestor first.
    Path ancestor = file.toAbsolutePath().getParent();
    while (ancestor != null && !Files.exists(ancestor)) {
      ancestor = ancestor.getParent();
    }
    if (ancestor != null && !Files.isDirectory(ancestor)) {
      throw new IllegalStateException(
          "A parent of the token signing key path is not a directory: " + ancestor);
    }
    if (Files.notExists(file)) {
      throw new IllegalStateException("No token signing key file at " + file.toAbsolutePath());
    }
    if (Files.exists(file) && !Files.isRegularFile(file)) {
      throw new IllegalStateException(
          "Token signing key path is not a regular file: " + file.toAbsolutePath());
    }
  }

  private static void requireNotDirectory(Path file) {
    if (Files.isDirectory(file)) {
      throw new IllegalStateException(
          "The compatibility public key path "
              + file.toAbsolutePath()
              + " is a directory; remove it so the server can write public_key.der");
    }
  }

  @SneakyThrows
  private static Optional<RSAPublicKey> publicKeyOf(RSAPrivateKey privateKey) {
    if (privateKey instanceof RSAPrivateCrtKey crtKey) {
      return Optional.of(
          (RSAPublicKey)
              KeyFactory.getInstance("RSA")
                  .generatePublic(
                      new RSAPublicKeySpec(crtKey.getModulus(), crtKey.getPublicExponent())));
    }
    return Optional.empty();
  }

  @SneakyThrows
  private static boolean initializeIfMissing(Path privateKeyFile) {
    Path parentDirectory = privateKeyFile.toAbsolutePath().getParent();
    if (parentDirectory != null) {
      Files.createDirectories(parentDirectory);
    }
    if (Files.isSymbolicLink(privateKeyFile) && Files.notExists(privateKeyFile)) {
      throw new IllegalStateException(
          "The private key path "
              + privateKeyFile.toAbsolutePath()
              + " is a dangling symbolic link: its target is missing; restore the target or remove"
              + " the link");
    }
    if (Files.notExists(privateKeyFile)) {
      log.info("Initializing security configuration.");
      KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
      keyPairGenerator.initialize(2048);
      KeyPair keyPair = keyPairGenerator.generateKeyPair();
      return writeOwnerOnly(privateKeyFile, keyPair.getPrivate().getEncoded());
    }
    return false;
  }

  private static void writePublicKeyIfMissing(Path file, RSAPublicKey publicKey) {
    try {
      if (Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
        if (Files.isSymbolicLink(file) && Files.notExists(file)) {
          log.warn("Compatibility public key path {} is a dangling symbolic link", file);
        }
        return;
      }
      createPublicKey(file, publicKey);
    } catch (IOException e) {
      log.warn(
          "Could not write compatibility public key file {}. The server will continue using the"
              + " public key derived from the private key.",
          file,
          e);
    }
  }

  private static void writeReplacementPublicKey(Path file, RSAPublicKey publicKey) {
    try {
      replacePublicKey(file, publicKey);
    } catch (IOException e) {
      log.warn(
          "Could not write compatibility public key file {}. The server will continue using the"
              + " public key derived from the private key.",
          file,
          e);
    }
  }

  private static boolean writeOwnerOnly(Path file, byte[] content) throws IOException {
    Path temporaryFile = createTempFile(file, "rw-------");
    Throwable failure = null;
    try {
      Files.write(temporaryFile, content);
      try {
        Files.createLink(file, temporaryFile);
        return true;
      } catch (FileAlreadyExistsException e) {
        return false;
      } catch (IOException | RuntimeException e) {
        throw hardLinkFailure(file, e);
      }
    } catch (IOException | RuntimeException e) {
      failure = e;
      throw e;
    } finally {
      deleteTemporaryFile(temporaryFile, failure);
    }
  }

  private static IOException hardLinkFailure(Path file, Exception cause) {
    return new IOException(
        "Cannot install key file "
            + file.toAbsolutePath()
            + " with a hard link: "
            + (cause.getMessage() == null ? cause.toString() : cause.getMessage())
            + "; set "
            + Property.TOKEN_SIGNING_PRIVATE_KEY_FILE.getKey()
            + " to an operator-provided key instead",
        cause);
  }

  private static void createPublicKey(Path file, RSAPublicKey publicKey) throws IOException {
    Path temporaryFile = createTempFile(file, "rw-r--r--");
    Throwable failure = null;
    try {
      Files.write(temporaryFile, publicKey.getEncoded());
      try {
        Files.move(temporaryFile, file);
      } catch (FileAlreadyExistsException e) {
        // Another start published the compatibility key first.
      }
    } catch (IOException | RuntimeException e) {
      failure = e;
      throw e;
    } finally {
      deleteTemporaryFile(temporaryFile, failure);
    }
  }

  private static void replacePublicKey(Path file, RSAPublicKey publicKey) throws IOException {
    Path temporaryFile = createTempFile(file, "rw-r--r--");
    Throwable failure = null;
    try {
      Files.write(temporaryFile, publicKey.getEncoded());
      Files.move(temporaryFile, file, StandardCopyOption.REPLACE_EXISTING);
    } catch (IOException | RuntimeException e) {
      failure = e;
      throw e;
    } finally {
      deleteTemporaryFile(temporaryFile, failure);
    }
  }

  private static void deleteTemporaryFile(Path temporaryFile, Throwable failure) {
    try {
      Files.deleteIfExists(temporaryFile);
    } catch (IOException cleanup) {
      if (failure == null) {
        log.warn(
            "Could not delete the temporary key file {}; delete it by hand",
            temporaryFile,
            cleanup);
        return;
      }
      failure.addSuppressed(cleanup);
    }
  }

  private static Path createTempFile(Path file, String permissions) throws IOException {
    Path parentDirectory = file.toAbsolutePath().getParent();
    String prefix = file.getFileName().toString();
    if (file.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      return Files.createTempFile(
          parentDirectory,
          prefix,
          ".der",
          PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString(permissions)));
    }
    return Files.createTempFile(parentDirectory, prefix, ".der");
  }

  @SneakyThrows
  private static void verifyKeyPair(
      byte[] signedProbe, RSAPublicKey publicKey, Path privateKeyFile, Path publicKeyFile) {
    String mismatchMessage =
        "The RSA keys in "
            + privateKeyFile.toAbsolutePath()
            + " and "
            + publicKeyFile.toAbsolutePath()
            + " do not match";
    try {
      Signature verifier = Signature.getInstance(KEY_PAIR_CHECK_SIGNATURE_ALGORITHM);
      verifier.initVerify(publicKey);
      verifier.update(KEY_PAIR_CHECK_PROBE);
      if (!verifier.verify(signedProbe)) {
        throw new IllegalStateException(mismatchMessage);
      }
    } catch (InvalidKeyException | SignatureException e) {
      throw new IllegalStateException(mismatchMessage, e);
    }
  }

  @SneakyThrows
  private static byte[] signProbe(RSAPrivateKey privateKey, Path privateKeyFile) {
    Signature signer = Signature.getInstance(KEY_PAIR_CHECK_SIGNATURE_ALGORITHM);
    try {
      signer.initSign(privateKey);
      signer.update(KEY_PAIR_CHECK_PROBE);
      return signer.sign();
    } catch (InvalidKeyException | SignatureException e) {
      throw new IllegalStateException(
          "The private key in "
              + privateKeyFile.toAbsolutePath()
              + " cannot sign with "
              + KEY_PAIR_CHECK_SIGNATURE_ALGORITHM
              + " (RS512)",
          e);
    }
  }

  public Algorithm algorithmRSA() {
    return Algorithm.RSA512(publicKey, privateKey);
  }

  public RSAPublicKey rsaPublicKey() {
    return publicKey;
  }

  public RSAPrivateKey rsaPrivateKey() {
    return privateKey;
  }

  @SneakyThrows
  private static RSAPublicKey readPublicKey(Path file) {
    X509EncodedKeySpec spec = new X509EncodedKeySpec(readKeyFile(file, "PUBLIC KEY"));
    try {
      return (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(spec);
    } catch (InvalidKeySpecException e) {
      throw new IllegalStateException(
          "Cannot read the RSA public key in " + file.toAbsolutePath(), e);
    }
  }

  @SneakyThrows
  private static RSAPrivateKey readPrivateKey(Path file) {
    PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(readKeyFile(file, "PRIVATE KEY"));
    try {
      RSAPrivateKey key = (RSAPrivateKey) KeyFactory.getInstance("RSA").generatePrivate(spec);
      requireCanSignRs512(key, file);
      return key;
    } catch (InvalidKeySpecException e) {
      throw new IllegalStateException(
          "Cannot read the RSA private key in "
              + file.toAbsolutePath()
              + "; expected an unencrypted RSA private key in PKCS #8 PEM or DER, or PKCS #1 PEM",
          e);
    }
  }

  // The server signs its tokens with RS512, which a very small RSA key cannot do. Fail here with an
  // error that names the key file.
  @SneakyThrows
  private static void requireCanSignRs512(RSAPrivateKey key, Path file) {
    Signature signature = Signature.getInstance("SHA512withRSA");
    try {
      signature.initSign(key);
      signature.sign();
    } catch (InvalidKeyException | SignatureException e) {
      throw new IllegalStateException(
          "Cannot sign tokens with RS512 using the RSA private key in "
              + file.toAbsolutePath()
              + ", which is "
              + key.getModulus().bitLength()
              + " bits: "
              + e.getMessage()
              + "; set "
              + Property.TOKEN_SIGNING_PRIVATE_KEY_FILE.getKey()
              + " to a working RSA key (2048 bits recommended), for example one created with"
              + " `openssl genrsa -out private_key.pem 2048`",
          e);
    }
  }

  /**
   * Reads a key file in DER, or the first PEM block of the given kind ({@code PRIVATE KEY} or
   * {@code PUBLIC KEY}), skipping others such as a certificate. A PKCS #1 private key ({@code BEGIN
   * RSA PRIVATE KEY}, as written by the Helm chart and some {@code openssl genrsa} versions) is
   * wrapped in PKCS #8.
   */
  private static byte[] readKeyFile(Path file, String kind) {
    byte[] content;
    try {
      content = Files.readAllBytes(file);
    } catch (IOException e) {
      throw new IllegalStateException("Cannot read the key file " + file.toAbsolutePath(), e);
    }
    Matcher pem = PEM_BLOCK.matcher(new String(content, StandardCharsets.US_ASCII));
    boolean foundPem = false;
    while (pem.find()) {
      foundPem = true;
      String type = pem.group(1);
      if (!type.endsWith(kind)) {
        continue;
      }
      if (type.contains("ENCRYPTED") || pem.group(2).contains("Proc-Type:")) {
        throw new IllegalStateException(
            "The key in "
                + file.toAbsolutePath()
                + " is encrypted; give the server an unencrypted key");
      }
      byte[] der;
      try {
        der = Base64.getMimeDecoder().decode(pem.group(2));
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException("Cannot read the PEM key in " + file.toAbsolutePath(), e);
      }
      return type.equals("RSA PRIVATE KEY") ? pkcs1ToPkcs8(der) : der;
    }
    if (foundPem) {
      throw new IllegalStateException("No " + kind + " PEM block in " + file.toAbsolutePath());
    }
    return content;
  }

  /** Wraps a PKCS #1 RSA private key in a PKCS #8 PrivateKeyInfo structure. */
  private static byte[] pkcs1ToPkcs8(byte[] pkcs1) {
    ByteArrayOutputStream privateKeyInfo = new ByteArrayOutputStream();
    privateKeyInfo.writeBytes(new byte[] {0x02, 0x01, 0x00}); // version 0
    privateKeyInfo.writeBytes(RSA_ALGORITHM_IDENTIFIER);
    privateKeyInfo.writeBytes(derElement(0x04, pkcs1));
    return derElement(0x30, privateKeyInfo.toByteArray());
  }

  private static byte[] derElement(int tag, byte[] content) {
    ByteArrayOutputStream element = new ByteArrayOutputStream();
    element.write(tag);
    if (content.length < 0x80) {
      element.write(content.length);
    } else {
      int lengthBytes = (Integer.SIZE - Integer.numberOfLeadingZeros(content.length) + 7) / 8;
      element.write(0x80 | lengthBytes);
      for (int i = lengthBytes - 1; i >= 0; i--) {
        element.write(content.length >>> (8 * i));
      }
    }
    element.writeBytes(content);
    return element.toByteArray();
  }
}
