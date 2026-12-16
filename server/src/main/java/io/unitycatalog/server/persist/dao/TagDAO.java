package io.unitycatalog.server.persist.dao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.Date;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.UuidGenerator;

/**
 * A tag assigned to one securable: a catalog, a schema, a table or a function. The assignment holds
 * only what was set directly on the securable. Tag reads return direct tags only; domain membership
 * also counts the tags of an enclosing catalog or schema, computed when read (see {@code
 * TagRepository}), so nothing here records it.
 *
 * <p>{@link #securableType} and {@link #source} are the lowercase values of the API's {@code
 * SecurableType} and {@code TagSource} enums; every stored row is {@link #SOURCE_MANUAL}.
 */
@Entity
@Table(
    name = "uc_tags",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uq_tags_securable_key",
          columnNames = {"securable_id", "tag_key"})
    },
    // Serves the find-by-tag lookup, which filters by key across securables.
    indexes = {@Index(name = "idx_tags_key", columnList = "tag_key")})
// Lombok annotations
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder
public class TagDAO {
  public static final String SOURCE_MANUAL = "manual";
  public static final String SOURCE_INHERITED = "inherited";

  @Id @UuidGenerator private UUID id;

  @Column(name = "securable_type", nullable = false, length = 32)
  private String securableType;

  @Column(name = "securable_id", nullable = false)
  private UUID securableId;

  @Column(name = "tag_key", nullable = false, length = 256)
  private String tagKey;

  // Null for a key-only tag.
  @Column(name = "tag_value", length = 256)
  private String tagValue;

  @Column(name = "source", nullable = false, length = 32)
  private String source;

  @Column(name = "create_time", nullable = false)
  private Date createTime;
}
