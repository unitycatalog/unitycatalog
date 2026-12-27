package io.unitycatalog.server.persist.secret;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.secret.CredentialSecretStore.SecretContext;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import javax.crypto.AEADBadTagException;
import org.junit.jupiter.api.Test;

public class EncryptedCredentialSecretStoreTest {
  private static final UUID CREDENTIAL_ID = UUID.randomUUID();
  private static final SecretContext CONTEXT =
      new SecretContext(CREDENTIAL_ID, "credential", "field");
  private static final EncryptedCredentialSecretStore STORE =
      new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));

  private static void assertCannotLoad(
      EncryptedCredentialSecretStore store, String stored, SecretContext context, String reason) {
    assertThatThrownBy(() -> store.load(stored, context))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining(reason)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);
  }

  @Test
  public void testValueLoadsOnlyWithItsKeyAndCredential() {
    String stored = STORE.store("value-1", CONTEXT);

    assertThat(stored).startsWith("v1:").doesNotContain("value-1");
    // A fresh nonce each time, so equal values do not look equal in the database.
    assertThat(STORE.store("value-1", CONTEXT)).isNotEqualTo(stored);
    assertThat(STORE.load(stored, CONTEXT)).isEqualTo("value-1");
    // A renamed credential keeps its stored value.
    assertThat(STORE.load(stored, new SecretContext(CREDENTIAL_ID, "renamed", "field")))
        .isEqualTo("value-1");

    // Copied to another credential or field.
    for (SecretContext other :
        List.of(
            new SecretContext(UUID.randomUUID(), "credential", "field"),
            new SecretContext(CREDENTIAL_ID, "credential", "other_field"))) {
      assertCannotLoad(STORE, stored, other, "does not decrypt");
    }
    // Changed in the database.
    String[] parts = stored.split(":", 3);
    byte[] payload = Base64.getDecoder().decode(parts[2]);
    payload[payload.length - 1] ^= 1;
    String changed = parts[0] + ":" + parts[1] + ":" + Base64.getEncoder().encodeToString(payload);
    assertCannotLoad(STORE, changed, CONTEXT, "does not decrypt with key " + parts[1]);
    // The failure keeps its cause for the logs.
    assertThatThrownBy(() -> STORE.load(changed, CONTEXT))
        .hasCauseInstanceOf(AEADBadTagException.class);
    // Read by a server with another key, or none.
    EncryptedCredentialSecretStore otherKey =
        new EncryptedCredentialSecretStore(
            Optional.of(Base64.getEncoder().encodeToString(new byte[32])));
    assertCannotLoad(otherKey, stored, CONTEXT, "encrypted with key " + parts[1]);
    assertCannotLoad(
        new EncryptedCredentialSecretStore(Optional.empty()),
        stored,
        CONTEXT,
        "no server.credential-encryption-key");
    // Not written by this store.
    assertCannotLoad(STORE, "value-1", CONTEXT, "not in a known format");
  }

  @Test
  public void testMalformedPayloadIsRefused() {
    String keyId = STORE.store("value-1", CONTEXT).split(":", 3)[1];
    assertCannotLoad(STORE, "v1:" + keyId + ":not base64!", CONTEXT, "does not decrypt");
    // A payload shorter than a nonce and a tag (12 + 16 bytes) cannot hold a value.
    for (int length : List.of(0, 11, 12, 27)) {
      String stored = "v1:" + keyId + ":" + Base64.getEncoder().encodeToString(new byte[length]);
      assertCannotLoad(STORE, stored, CONTEXT, "too short to decrypt");
    }
    String noValue = "v1:" + keyId + ":" + Base64.getEncoder().encodeToString(new byte[28]);
    assertCannotLoad(STORE, noValue, CONTEXT, "does not decrypt");
  }

  @Test
  public void testV1ValueStoredEarlierStillReads() {
    // Encrypted outside this class with the v1 format: its binding is "storage credential <id>
    // <field>". A value stored by an earlier server must read whatever the error messages say.
    SecretContext context =
        new SecretContext(
            UUID.fromString("00000000-0000-0000-0000-000000000001"),
            "credential",
            "secret_access_key");
    assertThat(STORE.load("v1:3eb1bd43:AAECAwQFBgcICQoLW4TXCbw1pJ1y8P5fmnP7SG2nSM0dT2uH", context))
        .isEqualTo("value-v1");
  }

  @Test
  public void testServerWithoutKeyRefusesToStore() {
    assertThatThrownBy(
            () -> new EncryptedCredentialSecretStore(Optional.empty()).store("value-1", CONTEXT))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("UC_SERVER_CREDENTIAL_ENCRYPTION_KEY")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
  }

  @Test
  public void testServerReadsTheKeyWhenItIsSet() {
    // A malformed key stops the server whenever it is set.
    Properties properties = new Properties();
    properties.setProperty(Property.CREDENTIAL_ENCRYPTION_KEY.getKey(), "not base64!");
    assertThatThrownBy(() -> EncryptedCredentialSecretStore.from(new ServerProperties(properties)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be 32 bytes encoded in base64");
    // Without one, the server starts and refuses only to store a secret.
    assertThatThrownBy(
            () ->
                EncryptedCredentialSecretStore.from(new ServerProperties(new Properties()))
                    .store("v", CONTEXT))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
  }

  private static EncryptedCredentialSecretStore storeFrom(String key, String previousKeys) {
    Properties properties = new Properties();
    if (key != null) {
      properties.setProperty("server.credential-encryption-key", key);
    }
    properties.setProperty("server.credential-encryption-previous-keys", previousKeys);
    return EncryptedCredentialSecretStore.from(new ServerProperties(properties));
  }

  @Test
  public void testValueStoredWithAPreviousKeyLoadsAfterRotation() {
    String stored = STORE.store("value-1", CONTEXT);
    String oldKeyId = stored.split(":", 3)[1];
    String newKey = Base64.getEncoder().encodeToString(new byte[32]);

    String otherKey =
        Base64.getEncoder().encodeToString("k".repeat(32).getBytes(StandardCharsets.UTF_8));
    EncryptedCredentialSecretStore rotated =
        storeFrom(newKey, otherKey + ", " + TestUtils.CREDENTIAL_ENCRYPTION_KEY);
    assertThat(rotated.load(stored, CONTEXT)).isEqualTo("value-1");
    // New values use the current key.
    String restored = rotated.store("value-1", CONTEXT);
    assertThat(restored.split(":", 3)[1]).isNotEqualTo(oldKeyId);
    assertThat(storeFrom(newKey, "").load(restored, CONTEXT)).isEqualTo("value-1");
    // Only a value stored with a previous key is stored again.
    assertThat(rotated.isOutdated(stored)).isTrue();
    assertThat(rotated.isOutdated(restored)).isFalse();
    assertThat(STORE.isOutdated(stored)).isFalse();
    assertThat(rotated.isOutdated(stored.replaceFirst("v1", "v2"))).isFalse();

    // Without the old key, the error names its id and where to add it.
    assertCannotLoad(
        storeFrom(newKey, ""),
        stored,
        CONTEXT,
        "encrypted with key "
            + oldKeyId
            + ", which the server does not have; add it to"
            + " server.credential-encryption-previous-keys");
  }

  @Test
  public void testPreviousKeysAreChecked() {
    String newKey = Base64.getEncoder().encodeToString(new byte[32]);
    for (String previous :
        List.of("not base64!", Base64.getEncoder().encodeToString(new byte[16]))) {
      assertThatThrownBy(
              () -> storeFrom(newKey, TestUtils.CREDENTIAL_ENCRYPTION_KEY + "," + previous))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(
              "server.credential-encryption-previous-keys must be 32 bytes encoded in base64")
          .hasMessageNotContaining(previous)
          .hasMessageNotContaining(TestUtils.CREDENTIAL_ENCRYPTION_KEY);
    }
    // Previous keys can only be read with a current key to re-encrypt with.
    assertThatThrownBy(() -> storeFrom(null, TestUtils.CREDENTIAL_ENCRYPTION_KEY))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("server.credential-encryption-previous-keys is set without")
        .hasMessageNotContaining(TestUtils.CREDENTIAL_ENCRYPTION_KEY);
    // The same key twice is allowed, as during a rotation; two different keys with one id are not.
    storeFrom(newKey, newKey + "," + newKey);
    String collidingKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAxJM=";
    String otherCollidingKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA0/Q=";
    for (String[] keys :
        List.of(
            new String[] {collidingKey, otherCollidingKey},
            new String[] {newKey, collidingKey + "," + otherCollidingKey})) {
      assertThatThrownBy(() -> storeFrom(keys[0], keys[1]))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(
              "Two different credential encryption keys have the same key id 93613343;"
                  + " replace one of them.");
    }
  }

  @Test
  public void testKeyMustBe256BitsInBase64() {
    for (String key : List.of("not base64!", Base64.getEncoder().encodeToString(new byte[16]))) {
      assertThatThrownBy(() -> new EncryptedCredentialSecretStore(Optional.of(key)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("must be 32 bytes encoded in base64")
          .hasMessageNotContaining(key);
    }
  }
}
