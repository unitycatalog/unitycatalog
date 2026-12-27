package io.unitycatalog.server.security;

import static io.unitycatalog.server.security.SecurityContext.Issuers.INTERNAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mockStatic;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.interfaces.DecodedJWT;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.InvalidKeyException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.SignatureException;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.spec.RSAPrivateKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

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
    // bin/uc-admin-token reads the same settings.
    assertThat(
            SecurityConfiguration.loadExisting(settings(privateKey), configurationFolder)
                .rsaPrivateKey())
        .isEqualTo(keyPair.getPrivate());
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

  @Test
  void rejectsDanglingPrivateKeySymlinkWithRecoveryMessage() throws Exception {
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Files.createSymbolicLink(privateKeyFile, keyDirectory.resolve("missing.der"));

    assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(privateKeyFile.toAbsolutePath().toString())
        .hasMessageContaining("dangling symbolic link: its target is missing");
    assertThat(Files.notExists(keyDirectory.resolve("missing.der"))).isTrue();
    assertThat(Files.isSymbolicLink(privateKeyFile)).isTrue();
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).containsExactly(privateKeyFile);
    }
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
    "directory, is not a regular file",
    "non-CRT key, has no public exponent"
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
      case "non-CRT key" -> Files.write(privateKey, nonCrtPrivateKey(newKeyPair()).getEncoded());
      default -> Files.write(privateKey, new byte[] {1, 2, 3});
    }

    assertThatThrownBy(() -> SecurityConfiguration.load(settings(privateKey), configurationFolder))
        .hasMessageContaining(message)
        .hasMessageContaining(privateKey.toString());
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"signing.key", "sub/signing.key"})
  void reportsAParentThatIsNotADirectory(String keyPath) throws Exception {
    Path parent = keyDirectory.resolve("not-a-directory");
    Files.writeString(parent, "regular file");
    Path privateKey = parent.resolve(keyPath);

    assertThatThrownBy(() -> SecurityConfiguration.load(settings(privateKey), configurationFolder))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "A parent of the token signing key path is not a directory: "
                + parent.toAbsolutePath());
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  // A missing parent directory is a missing key file, not a parent that is not a directory.
  @Test
  void reportsAKeyUnderAMissingDirectoryAsMissing() throws Exception {
    Path privateKey = keyDirectory.resolve("missing/signing.key");

    assertThatThrownBy(() -> SecurityConfiguration.load(settings(privateKey), configurationFolder))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("No token signing key file at " + privateKey.toAbsolutePath());
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  @Test
  void loadsAnExistingKeyWithoutGeneratingOne() throws Exception {
    ServerProperties noSettings = new ServerProperties(new Properties());
    PrintStream discard = new PrintStream(OutputStream.nullOutputStream());
    assertThatThrownBy(() -> AdminTokenCommand.run(noSettings, configurationFolder, discard))
        .hasMessageContaining("No token signing key file at");
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }

    // bin/uc-admin-token uses the key the server generated.
    SecurityConfiguration generated = new SecurityConfiguration(configurationFolder);
    assertThat(SecurityConfiguration.loadExisting(noSettings, configurationFolder).rsaPrivateKey())
        .isEqualTo(generated.rsaPrivateKey());

    // The command prints only the token, and the server's key verifies it.
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    AdminTokenCommand.run(
        noSettings, configurationFolder, new PrintStream(out, true, StandardCharsets.UTF_8));
    List<String> lines = out.toString(StandardCharsets.UTF_8).lines().toList();
    assertThat(lines).hasSize(1);
    DecodedJWT token =
        JWT.require(generated.algorithmRSA()).withIssuer(INTERNAL).build().verify(lines.get(0));
    assertThat(token.getClaim(JwtClaim.SUBJECT.key()).asString()).isEqualTo("admin");
  }

  @Test
  void adminTokenCommandReadsTheConfigurationFolderFromTheEnvironment(
      @TempDir Path workingDirectory) throws Exception {
    new SecurityConfiguration(configurationFolder);
    ProcessBuilder pb =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                AdminTokenCommand.class.getName())
            .directory(workingDirectory.toFile())
            .redirectErrorStream(true);
    pb.environment().keySet().removeIf(key -> key.startsWith("UC_"));
    pb.environment().put("UC_SERVER_CONFIGURATION_FOLDER", configurationFolder.toString());
    Process process = pb.start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(process.waitFor(60, TimeUnit.SECONDS)).isTrue();
    assertThat(process.exitValue()).as(output).isZero();
  }

  @Test
  void adminTokenCommandDoesNotCreateServerLog(@TempDir Path workingDirectory) throws Exception {
    new SecurityConfiguration(configurationFolder);
    Path logConfigFolder = Files.createDirectories(workingDirectory.resolve("etc/conf"));
    Files.writeString(
        logConfigFolder.resolve("server.log4j2.properties"),
        String.join(
            "\n",
            "appenders = console, file",
            "appender.console.type = Console",
            "appender.console.name = Console",
            "appender.console.target = SYSTEM_OUT",
            "appender.console.layout.type = PatternLayout",
            "appender.console.layout.pattern = SERVERLOG %msg%n",
            "appender.file.type = File",
            "appender.file.name = File",
            "appender.file.fileName = etc/logs/server.log",
            "appender.file.layout.type = PatternLayout",
            "appender.file.layout.pattern = %msg%n",
            "rootLogger.level = info",
            "rootLogger.appenderRefs = console, file",
            "rootLogger.appenderRef.console.ref = Console",
            "rootLogger.appenderRef.file.ref = File",
            ""));
    ProcessBuilder pb =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                AdminTokenCommand.class.getName())
            .directory(workingDirectory.toFile())
            .redirectError(ProcessBuilder.Redirect.DISCARD);
    pb.environment().keySet().removeIf(key -> key.startsWith("UC_"));
    pb.environment().put("UC_SERVER_CONFIGURATION_FOLDER", configurationFolder.toString());
    Process process = pb.start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(process.waitFor(60, TimeUnit.SECONDS)).isTrue();
    assertThat(process.exitValue()).as(output).isZero();

    // Only the token is printed, and the server's log file is not created.
    assertThat(output.lines().toList()).as(output).hasSize(1);
    assertThat(workingDirectory.resolve("etc/logs/server.log")).doesNotExist();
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

  @Test
  void derivesPublicKeyWithoutReplacingExistingCompatibilityFile() throws Exception {
    KeyPair signingKeyPair = newKeyPair();
    KeyPair mismatchedKeyPair = newKeyPair();
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.write(
        configurationFolder.resolve("private_key.der"), signingKeyPair.getPrivate().getEncoded());
    byte[] existingPublicKey = mismatchedKeyPair.getPublic().getEncoded();
    Files.write(publicKeyFile, existingPublicKey);

    SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);

    assertThat(configuration.rsaPublicKey()).isEqualTo(signingKeyPair.getPublic());
    assertThat(Files.readAllBytes(publicKeyFile)).isEqualTo(existingPublicKey);
  }

  @Test
  void leavesMalformedPublicKeyWhenPrivateKeyHasCrtFields() throws Exception {
    KeyPair keyPair = newKeyPair();
    Files.write(configurationFolder.resolve("private_key.der"), keyPair.getPrivate().getEncoded());
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.write(publicKeyFile, new byte[] {1, 2, 3});

    SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);

    assertThat(configuration.rsaPublicKey()).isEqualTo(keyPair.getPublic());
    assertThat(Files.readAllBytes(publicKeyFile)).containsExactly(1, 2, 3);
  }

  @Test
  void preservesPrivateKeyAndRecreatesMissingPublicKey() throws Exception {
    KeyPair keyPair = newKeyPair();
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    byte[] privateKey = keyPair.getPrivate().getEncoded();
    Files.write(privateKeyFile, privateKey);

    SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);

    assertThat(Files.readAllBytes(privateKeyFile)).isEqualTo(privateKey);
    assertThat(Files.readAllBytes(publicKeyFile)).isEqualTo(keyPair.getPublic().getEncoded());
    if (configurationFolder.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      Path permissionReference =
          Files.createTempFile(
              configurationFolder,
              "public-key-mode-reference",
              ".tmp",
              PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-r--r--")));
      assertThat(Files.getPosixFilePermissions(publicKeyFile))
          .isEqualTo(Files.getPosixFilePermissions(permissionReference));
    }
    assertThat(configuration.rsaPublicKey()).isEqualTo(keyPair.getPublic());
  }

  @Test
  void replacesStalePublicKeyWhenGeneratingPrivateKey() throws Exception {
    KeyPair staleKeyPair = newKeyPair();
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.write(publicKeyFile, staleKeyPair.getPublic().getEncoded());

    SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);

    assertThat(configuration.rsaPublicKey()).isNotEqualTo(staleKeyPair.getPublic());
    assertThat(Files.readAllBytes(publicKeyFile))
        .isEqualTo(configuration.rsaPublicKey().getEncoded());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rejectsCompatibilityPublicKeyDirectoryBeforeGeneratingPrivateKey(boolean nonEmpty)
      throws Exception {
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.createDirectory(publicKeyFile);
    Path occupant = nonEmpty ? Files.createFile(publicKeyFile.resolve("occupant")) : null;

    assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("The compatibility public key path")
        .hasMessageContaining(publicKeyFile.toAbsolutePath().toString())
        .hasMessageContaining("is a directory");

    assertThat(publicKeyFile).isDirectory();
    if (nonEmpty) {
      assertThat(occupant).exists();
    }
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).containsExactly(publicKeyFile);
    }
  }

  @Test
  void startsWhenCompatibilityPublicKeyCannotBeCreated() throws Exception {
    KeyPair keyPair = newKeyPair();
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.write(privateKeyFile, keyPair.getPrivate().getEncoded());

    try (MockedStatic<Files> files = mockStatic(Files.class, Mockito.CALLS_REAL_METHODS)) {
      files
          .when(
              () ->
                  Files.write(
                      argThat(
                          file ->
                              file.getParent().equals(configurationFolder)
                                  && file.getFileName().toString().startsWith("public_key.der")),
                      any(byte[].class)))
          .thenThrow(new IOException("No space left on device"));

      SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);

      assertThat(configuration.rsaPublicKey()).isEqualTo(keyPair.getPublic());
    }
    assertThat(publicKeyFile).doesNotExist();
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).containsExactly(privateKeyFile);
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"Operation not supported", "Operation not permitted", "Permission denied"})
  void reportsHintForOperationNotPermittedLinkFailure(String failureReason) throws Exception {
    FileSystemException failure = new FileSystemException(null, null, failureReason);
    try (MockedStatic<Files> files = mockStatic(Files.class, Mockito.CALLS_REAL_METHODS)) {
      files.when(() -> Files.createLink(any(Path.class), any(Path.class))).thenThrow(failure);

      assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("Cannot install key file")
          .hasMessageContaining(failureReason)
          .hasMessageContaining("server.token-signing-private-key-file")
          .hasCause(failure);
    }
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  @Test
  void preservesNonCapabilityHardLinkFailureAndSuppressesCleanupFailure() throws Exception {
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    AtomicReference<Path> stagedPrivateKey = new AtomicReference<>();
    FileSystemException linkFailure = new FileSystemException(null, null, "Permission denied");
    IOException cleanupFailure = new IOException("cleanup failed");

    try (MockedStatic<Files> files = mockStatic(Files.class, Mockito.CALLS_REAL_METHODS)) {
      files.when(() -> Files.createLink(any(Path.class), any(Path.class))).thenThrow(linkFailure);
      files
          .when(
              () ->
                  Files.write(
                      argThat(
                          file ->
                              file != null
                                  && file.getParent().equals(configurationFolder)
                                  && file.getFileName().toString().startsWith("private_key.der")
                                  && !file.equals(privateKeyFile)),
                      any(byte[].class)))
          .thenAnswer(
              invocation -> {
                stagedPrivateKey.set(invocation.getArgument(0));
                return invocation.callRealMethod();
              });
      files.when(() -> Files.deleteIfExists(any(Path.class))).thenThrow(cleanupFailure);

      assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
          .isInstanceOf(IOException.class)
          .hasCause(linkFailure)
          .satisfies(error -> assertThat(error.getSuppressed()).contains(cleanupFailure));
    }
    assertThat(stagedPrivateKey.get()).isNotNull();
    Files.deleteIfExists(stagedPrivateKey.get());
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).isEmpty();
    }
  }

  @Test
  void startsAndWarnsWhenTemporaryKeyFileCannotBeRemovedAfterInstall() throws Exception {
    Logger logger = (Logger) LogManager.getLogger(SecurityConfiguration.class);
    Level previousLevel = logger.getLevel();
    CapturingAppender appender = new CapturingAppender();
    appender.start();
    logger.addAppender(appender);
    Configurator.setLevel(logger.getName(), Level.WARN);

    try (MockedStatic<Files> files = mockStatic(Files.class, Mockito.CALLS_REAL_METHODS)) {
      files.when(() -> Files.deleteIfExists(any(Path.class))).thenThrow(new IOException("denied"));

      SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);

      assertThat(configuration.rsaPrivateKey()).isNotNull();
      assertThat(configuration.rsaPublicKey()).isNotNull();
      assertThat(configurationFolder.resolve("private_key.der")).exists();
      assertThat(configurationFolder.resolve("public_key.der")).exists();
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }

    assertThat(appender.warnings)
        .anySatisfy(
            warning ->
                assertThat(warning)
                    .startsWith("Could not delete the temporary key file")
                    .contains(configurationFolder.toString()));
  }

  private static final class CapturingAppender extends AbstractAppender {

    private final List<String> warnings = new CopyOnWriteArrayList<>();

    private CapturingAppender() {
      super(
          "SecurityConfigurationTest",
          null,
          null,
          true,
          org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      if (event.getLevel() == Level.WARN) {
        warnings.add(event.getMessage().getFormattedMessage());
      }
    }
  }

  @Test
  void publishesCompatibilityPublicKeyWithMoveWithoutHardLink() throws Exception {
    KeyPair keyPair = newKeyPair();
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.write(privateKeyFile, keyPair.getPrivate().getEncoded());

    try (MockedStatic<Files> files = mockStatic(Files.class, Mockito.CALLS_REAL_METHODS)) {
      files
          .when(() -> Files.move(any(Path.class), eq(publicKeyFile)))
          .thenAnswer(
              invocation -> {
                invocation.callRealMethod();
                throw new FileAlreadyExistsException(publicKeyFile.toString());
              });
      SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);
      assertThat(configuration.rsaPublicKey()).isEqualTo(keyPair.getPublic());
      files.verify(() -> Files.createLink(any(Path.class), any(Path.class)), Mockito.never());
      files.verify(() -> Files.move(any(Path.class), eq(publicKeyFile)));
    }
    assertThat(Files.readAllBytes(publicKeyFile)).isEqualTo(keyPair.getPublic().getEncoded());
  }

  @Test
  void concurrentFirstStartsInstallAMatchingKeyPair() throws Exception {
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    CyclicBarrier start = new CyclicBarrier(2);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<SecurityConfiguration> first =
          executor.submit(
              () -> {
                start.await(10, TimeUnit.SECONDS);
                return new SecurityConfiguration(configurationFolder);
              });
      Future<SecurityConfiguration> second =
          executor.submit(
              () -> {
                start.await(10, TimeUnit.SECONDS);
                return new SecurityConfiguration(configurationFolder);
              });

      SecurityConfiguration firstConfiguration = first.get(30, TimeUnit.SECONDS);
      SecurityConfiguration secondConfiguration = second.get(30, TimeUnit.SECONDS);
      assertThat(firstConfiguration.rsaPublicKey()).isEqualTo(secondConfiguration.rsaPublicKey());
      assertThat(firstConfiguration.rsaPrivateKey()).isEqualTo(secondConfiguration.rsaPrivateKey());
      SecurityConfiguration persistedConfiguration = new SecurityConfiguration(configurationFolder);
      assertThat(firstConfiguration.rsaPrivateKey())
          .isEqualTo(persistedConfiguration.rsaPrivateKey());
      assertThat(Files.readAllBytes(publicKeyFile))
          .isEqualTo(firstConfiguration.rsaPublicKey().getEncoded());
      assertThat(Files.readAllBytes(privateKeyFile))
          .isEqualTo(firstConfiguration.rsaPrivateKey().getEncoded());
    } finally {
      executor.shutdownNow();
    }
    try (var files = Files.list(configurationFolder)) {
      assertThat(files).containsExactlyInAnyOrder(privateKeyFile, publicKeyFile);
    }
  }

  @Test
  void generatedPrivateKeyStagingFileIsGitIgnored() throws Exception {
    Path repositoryRoot = gitRepositoryRoot();
    assumeTrue(repositoryRoot != null, "Git and repository metadata are required for this check");
    List<Path> stagedPrivateKeyFiles = new ArrayList<>();
    try (MockedStatic<Files> files = mockStatic(Files.class, Mockito.CALLS_REAL_METHODS)) {
      files
          .when(
              () ->
                  Files.write(
                      argThat(
                          file ->
                              file != null
                                  && file.getParent().equals(configurationFolder)
                                  && file.getFileName().toString().startsWith("private_key.der")),
                      any(byte[].class)))
          .thenAnswer(
              invocation -> {
                stagedPrivateKeyFiles.add(invocation.getArgument(0));
                return invocation.callRealMethod();
              });

      new SecurityConfiguration(configurationFolder);
    }

    assertThat(stagedPrivateKeyFiles).hasSize(1);
    String stagedPath = "etc/conf/" + stagedPrivateKeyFiles.get(0).getFileName();
    Process ignored =
        new ProcessBuilder("git", "check-ignore", "-q", stagedPath)
            .directory(repositoryRoot.toFile())
            .start();
    boolean completed = ignored.waitFor(5, TimeUnit.SECONDS);
    if (!completed) {
      ignored.destroyForcibly();
    }
    assertThat(completed).as("git check-ignore should finish promptly").isTrue();
    assertThat(ignored.exitValue()).as("git check-ignore " + stagedPath).isZero();
  }

  private static Path gitRepositoryRoot() throws Exception {
    Process process;
    try {
      process =
          new ProcessBuilder("git", "rev-parse", "--show-toplevel")
              .directory(new File(System.getProperty("user.dir")))
              .start();
    } catch (IOException e) {
      return null;
    }
    if (!process.waitFor(5, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      return null;
    }
    if (process.exitValue() != 0) {
      return null;
    }
    return Path.of(new String(process.getInputStream().readAllBytes()).trim());
  }

  @Test
  void loadsExistingNonCrtKeyPairFromConfigurationFolder() throws Exception {
    KeyPair keyPair = newKeyPair();
    PrivateKey nonCrtKey = nonCrtPrivateKey(keyPair);
    assertThat(nonCrtKey).isNotInstanceOf(RSAPrivateCrtKey.class);
    Files.write(configurationFolder.resolve("private_key.der"), nonCrtKey.getEncoded());
    Files.write(configurationFolder.resolve("public_key.der"), keyPair.getPublic().getEncoded());

    SecurityConfiguration configuration = new SecurityConfiguration(configurationFolder);

    assertThat(configuration.rsaPrivateKey()).isEqualTo(nonCrtKey);
    assertThat(configuration.rsaPublicKey()).isEqualTo(keyPair.getPublic());
  }

  @Test
  void rejectsMismatchedNonCrtKeyPairFromConfigurationFolder() throws Exception {
    KeyPair signingKeyPair = newKeyPair();
    KeyPair mismatchedKeyPair = newKeyPair();
    PrivateKey nonCrtKey = nonCrtPrivateKey(signingKeyPair);
    Files.write(configurationFolder.resolve("private_key.der"), nonCrtKey.getEncoded());
    Files.write(
        configurationFolder.resolve("public_key.der"), mismatchedKeyPair.getPublic().getEncoded());

    assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
        .hasMessageContaining("do not match");
  }

  @Test
  void rejectsNonCrtKeysWithDifferentModulusSizes() throws Exception {
    KeyPair signingKeyPair = newKeyPair();
    KeyPair mismatchedKeyPair = newKeyPair(4096);
    PrivateKey nonCrtKey = nonCrtPrivateKey(signingKeyPair);
    Files.write(configurationFolder.resolve("private_key.der"), nonCrtKey.getEncoded());
    Files.write(
        configurationFolder.resolve("public_key.der"), mismatchedKeyPair.getPublic().getEncoded());

    assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
        .hasMessageContaining("do not match")
        .hasCauseInstanceOf(SignatureException.class);
  }

  @Test
  void rejectsNonCrtKeyWithShortMismatchedPublicKey() throws Exception {
    KeyPair signingKeyPair = newKeyPair();
    KeyPair shortKeyPair = newKeyPair(512);
    PrivateKey nonCrtKey = nonCrtPrivateKey(signingKeyPair);
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.write(privateKeyFile, nonCrtKey.getEncoded());
    Files.write(publicKeyFile, shortKeyPair.getPublic().getEncoded());

    assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(privateKeyFile.toAbsolutePath().toString())
        .hasMessageContaining(publicKeyFile.toAbsolutePath().toString())
        .hasMessageContaining("do not match")
        .hasCauseInstanceOf(InvalidKeyException.class);
  }

  @Test
  void reportsMatchingNonCrtKeyThatIsTooShortToSign() throws Exception {
    KeyPair shortKeyPair = newKeyPair(512);
    PrivateKey nonCrtKey = nonCrtPrivateKey(shortKeyPair);
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    Files.write(privateKeyFile, nonCrtKey.getEncoded());
    Files.write(publicKeyFile, shortKeyPair.getPublic().getEncoded());

    assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(privateKeyFile.toAbsolutePath().toString())
        .hasMessageContaining("Cannot sign tokens with RS512")
        .satisfies(error -> assertThat(error.getMessage()).doesNotContain("do not match"))
        .hasCauseInstanceOf(InvalidKeyException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"missing", "malformed", "certificate only"})
  void rejectsNonCrtKeyWithoutUsablePublicKey(String publicKeyProblem) throws Exception {
    KeyPair keyPair = newKeyPair();
    PrivateKey nonCrtKey = nonCrtPrivateKey(keyPair);
    Path privateKeyFile = configurationFolder.resolve("private_key.der");
    Path publicKeyFile = configurationFolder.resolve("public_key.der");
    byte[] privateKeyBytes = nonCrtKey.getEncoded();
    Files.write(privateKeyFile, privateKeyBytes);

    switch (publicKeyProblem) {
      case "malformed" -> Files.write(publicKeyFile, new byte[] {1, 2, 3});
      case "certificate only" ->
          Files.writeString(publicKeyFile, pem("CERTIFICATE", new byte[] {0x30, 0x00}));
      default -> {}
    }

    String expectedMessage =
        switch (publicKeyProblem) {
          case "missing" -> "has no public exponent";
          case "malformed" -> "Cannot read the RSA public key";
          default -> "No PUBLIC KEY PEM block";
        };
    assertThatThrownBy(() -> new SecurityConfiguration(configurationFolder))
        .hasMessageContaining(expectedMessage)
        .hasMessageContaining(publicKeyFile.toAbsolutePath().toString())
        .satisfies(
            exception -> {
              if (publicKeyProblem.equals("missing")) {
                assertThat(exception)
                    .hasMessageContaining(privateKeyFile.toAbsolutePath().toString());
              }
            });
    assertThat(Files.readAllBytes(privateKeyFile)).isEqualTo(privateKeyBytes);
    if (publicKeyProblem.equals("missing")) {
      assertThat(publicKeyFile).doesNotExist();
    }
  }

  private static PrivateKey nonCrtPrivateKey(KeyPair keyPair) throws Exception {
    RSAPrivateCrtKey crtKey = (RSAPrivateCrtKey) keyPair.getPrivate();
    return KeyFactory.getInstance("RSA")
        .generatePrivate(new RSAPrivateKeySpec(crtKey.getModulus(), crtKey.getPrivateExponent()));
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
    return newKeyPair(2048);
  }

  private static KeyPair newKeyPair(int keySize) throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(keySize);
    return generator.generateKeyPair();
  }
}
