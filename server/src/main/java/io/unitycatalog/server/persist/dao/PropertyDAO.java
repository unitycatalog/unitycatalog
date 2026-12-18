package io.unitycatalog.server.persist.dao;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.ValidationUtils;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;
import org.hibernate.annotations.UuidGenerator;

// Hibernate annotations
@Entity
@Table(
    name = "uc_properties",
    uniqueConstraints = {
      @UniqueConstraint(columnNames = {"entity_id", "entity_type", "property_key"})
    })
// Lombok annotations
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@ToString
@Builder
public class PropertyDAO {
  public static final int MAX_KEY_LENGTH = 255;

  private static final int MAX_SHOWN_KEY_LENGTH = 64;

  @Id
  @UuidGenerator
  @Column(name = "id", updatable = false, nullable = false)
  private UUID id;

  @Column(name = "entity_id", nullable = false)
  private UUID entityId;

  @Column(name = "entity_type", nullable = false)
  private String entityType;

  @Column(name = "property_key", nullable = false, length = MAX_KEY_LENGTH)
  private String key;

  @Column(name = "property_value", nullable = false, length = 16777215)
  private String value;

  /**
   * Builds the rows that store {@code properties}.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} for a property the table cannot
   *     store; see {@link #validate}
   */
  public static List<PropertyDAO> from(
      Map<String, String> properties, UUID entityId, String entityType) {
    return from(properties, List.of(), entityId, entityType);
  }

  /**
   * Builds the rows that replace an entity's {@code stored} properties with {@code properties}.
   *
   * <p>Only a property that is new or whose value changed is checked. A property stored before
   * these checks existed, such as a key of more than 255 UTF-16 code units on PostgreSQL or MySQL,
   * is carried forward unchanged, so an update does not fail on a property it did not touch.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} for a new or changed property the
   *     table cannot store; see {@link #validate}
   */
  public static List<PropertyDAO> from(
      Map<String, String> properties, List<PropertyDAO> stored, UUID entityId, String entityType) {
    if (properties == null) {
      return new ArrayList<>();
    }
    Map<String, String> storedValues = toMap(stored);
    properties.forEach(
        (key, value) -> {
          if (!storedValues.containsKey(key) || !Objects.equals(storedValues.get(key), value)) {
            validate(key, value);
          }
        });
    return properties.entrySet().stream()
        .map(
            entry ->
                PropertyDAO.builder()
                    .key(entry.getKey())
                    .value(entry.getValue())
                    .entityId(entityId)
                    .entityType(entityType)
                    .build())
        .collect(Collectors.toList());
  }

  /**
   * Checks that the table can store a property.
   *
   * <p>A key is measured in UTF-16 code units, as H2 measures its varchar(255), so a character
   * outside the Basic Multilingual Plane, such as an emoji, counts as two. PostgreSQL and MySQL
   * count characters, so this bound is the one every database can store.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} for a key longer than {@link
   *     #MAX_KEY_LENGTH} UTF-16 code units, a null value, or a NUL character in the key or value,
   *     which PostgreSQL text cannot store
   */
  public static void validate(String key, String value) {
    String shownKey = abbreviate(key.replace("\0", "\\u0000"));
    ValidationUtils.checkArgument(
        key.length() <= MAX_KEY_LENGTH,
        "Property keys cannot be longer than %s characters, counting an emoji or another"
            + " character outside the Basic Multilingual Plane as two: '%s'.",
        MAX_KEY_LENGTH,
        shownKey);
    ValidationUtils.checkArgument(value != null, "Property '%s' has no value.", shownKey);
    ValidationUtils.checkArgument(
        key.indexOf('\0') < 0 && value.indexOf('\0') < 0,
        "Property keys and values cannot contain the NUL character (\\u0000): '%s'.",
        shownKey);
  }

  /** Shortens a key for an error message, without cutting a surrogate pair in half. */
  private static String abbreviate(String key) {
    if (key.length() <= MAX_SHOWN_KEY_LENGTH) {
      return key;
    }
    int end = MAX_SHOWN_KEY_LENGTH - "...".length();
    if (Character.isHighSurrogate(key.charAt(end - 1))) {
      end--;
    }
    return key.substring(0, end) + "...";
  }

  public static Map<String, String> toMap(List<PropertyDAO> propertyDAOList) {
    return propertyDAOList.stream()
        .collect(Collectors.toMap(PropertyDAO::getKey, PropertyDAO::getValue));
  }
}
