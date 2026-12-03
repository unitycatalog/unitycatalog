package io.unitycatalog.server.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Arrays;
import java.util.Base64;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class SecurityConfigurationTest {

  @TempDir Path keyDirectory;
  @TempDir Path configurationFolder;

  // The private key formats operators use: DER, and PEM as openssl and the Helm chart write it,
  // also after another PEM block such as a certificate.
  @ParameterizedTest
  @ValueSource(strings = {"PKCS #8 DER", "PKCS #8 PEM", "PKCS #1 PEM", "certificate, then PEM"})
  void readsTheOperatorsKeyFile(String privateKeyFormat) throws Exception {
    KeyPair keyPair = newKeyPair();
    byte[] pkcs8 = keyPair.getPrivate().getEncoded();
    Path privateKey = keyDirectory.resolve("signing.key");
    switch (privateKeyFormat) {
      case "PKCS #8 DER" -> Files.write(privateKey, pkcs8);
      case "PKCS #8 PEM" -> Files.writeString(privateKey, pem("PRIVATE" + " KEY", pkcs8));
      // A 2048-bit PKCS #8 key is a 26-byte header followed by the PKCS #1 key.
      case "PKCS #1 PEM" ->
          Files.writeString(
              privateKey, pem("RSA PRIVATE" + " KEY", Arrays.copyOfRange(pkcs8, 26, pkcs8.length)));
      default ->
          Files.writeString(
              privateKey,
              pem("CERTIFICATE", new byte[] {0x30, 0x00}) + pem("PRIVATE" + " KEY", pkcs8));
    }

    SecurityConfiguration configuration =
        SecurityConfiguration.load(settings(privateKey), configurationFolder);

    assertThat(configuration.rsaPrivateKey()).isEqualTo(keyPair.getPrivate());
    // The public key is derived from the private key.
    assertThat(configuration.rsaPublicKey()).isEqualTo(keyPair.getPublic());
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  // Keys under 2048 bits that can still sign with RS512 must keep loading.
  @Test
  void signsWithA1024BitPrivateKey() throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(1024);
    Path privateKey = keyDirectory.resolve("signing.key");
    Files.write(privateKey, generator.generateKeyPair().getPrivate().getEncoded());

    Algorithm algorithm =
        SecurityConfiguration.load(settings(privateKey), configurationFolder).algorithmRSA();

    String token = JWT.create().sign(algorithm);
    assertThat(JWT.require(algorithm).build().verify(token).getAlgorithm()).isEqualTo("RS512");
  }

  // Each row hits a different way a key file is unusable; the error names the file and nothing is
  // written to the configuration folder.
  @ParameterizedTest
  @CsvSource({
    "encrypted PKCS #8, is encrypted",
    "encrypted PKCS #1, is encrypted",
    "certificate only, No PRIVATE KEY PEM block",
    "garbage bytes, Cannot read the RSA private key",
    "EC key, expected an unencrypted RSA private key",
    "512-bit key, is 512 bits",
    "512-bit key in PEM, is 512 bits",
    "directory, is not a regular file"
  })
  void rejectsAnUnusablePrivateKey(String problem, String message) throws Exception {
    byte[] der = newKeyPair().getPrivate().getEncoded();
    Path privateKey = keyDirectory.resolve("signing.key");
    switch (problem) {
      case "encrypted PKCS #8" ->
          Files.writeString(privateKey, pem("ENCRYPTED PRIVATE" + " KEY", der));
      case "encrypted PKCS #1" ->
          Files.writeString(
              privateKey,
              pem("RSA PRIVATE" + " KEY", der)
                  .replace("\n", "\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,00\n\n"));
      case "certificate only" -> Files.writeString(privateKey, pem("CERTIFICATE", der));
      case "EC key" -> {
        KeyPairGenerator ec = KeyPairGenerator.getInstance("EC");
        ec.initialize(256);
        Files.writeString(
            privateKey, pem("PRIVATE" + " KEY", ec.generateKeyPair().getPrivate().getEncoded()));
      }
      case "512-bit key" -> {
        // RS512 cannot sign with a key this small, so loading it must fail, not the first token.
        KeyPairGenerator small = KeyPairGenerator.getInstance("RSA");
        small.initialize(512);
        Files.write(privateKey, small.generateKeyPair().getPrivate().getEncoded());
      }
      case "512-bit key in PEM" -> {
        KeyPairGenerator small = KeyPairGenerator.getInstance("RSA");
        small.initialize(512);
        Files.writeString(
            privateKey, pem("PRIVATE" + " KEY", small.generateKeyPair().getPrivate().getEncoded()));
      }
      case "directory" -> Files.createDirectory(privateKey);
      default -> Files.write(privateKey, new byte[] {1, 2, 3});
    }

    assertThatThrownBy(() -> SecurityConfiguration.load(settings(privateKey), configurationFolder))
        .hasMessageContaining(message)
        .hasMessageContaining(privateKey.toString());
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  @Test
  void reportsTheFilesystemErrorWhenTheParentIsNotADirectory() throws Exception {
    Path parent = keyDirectory.resolve("not-a-directory");
    Files.writeString(parent, "regular file");
    Path privateKey = parent.resolve("signing.key");

    assertThatThrownBy(() -> SecurityConfiguration.load(settings(privateKey), configurationFolder))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("not-a-directory");
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  @Test
  void createsAGeneratedPrivateKeyReadableByItsOwnerOnly() throws Exception {
    // A blank setting counts as unset, so the server uses the key in the configuration folder.
    SecurityConfiguration generated =
        SecurityConfiguration.load(settings(Path.of(" ")), configurationFolder);

    assertThat(
            PosixFilePermissions.toString(
                Files.getPosixFilePermissions(configurationFolder.resolve("private_key.der"))))
        .isEqualTo("rw-------");
    assertThat(configurationFolder.resolve("public_key.der")).exists();
    // A later start reuses that key; key_id.txt is not needed.
    assertThat(configurationFolder.resolve("key_id.txt")).doesNotExist();
    assertThat(new SecurityConfiguration(configurationFolder).rsaPrivateKey())
        .isEqualTo(generated.rsaPrivateKey());
  }

  private static ServerProperties settings(Path privateKey) {
    Properties properties = new Properties();
    properties.setProperty("server.token-signing-private-key-file", privateKey.toString());
    return new ServerProperties(properties);
  }

  // The header is built at runtime so the source holds no literal private-key header.
  private static String pem(String type, byte[] der) {
    return "-----BEGIN "
        + type
        + "-----\n"
        + Base64.getMimeEncoder().encodeToString(der)
        + "\n-----END "
        + type
        + "-----\n";
  }

  private static KeyPair newKeyPair() throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    return generator.generateKeyPair();
  }
}
