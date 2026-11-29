package io.unitycatalog.server.persist.dao;

import jakarta.persistence.Column;
import jakarta.persistence.Id;
import jakarta.persistence.MappedSuperclass;
import java.util.Optional;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;

@MappedSuperclass
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@SuperBuilder
@EqualsAndHashCode
public class IdentifiableDAO implements UuidEntity {
  public static final int MAX_NAME_LENGTH = 255;

  @Id
  @Column(name = "id")
  private UUID id;

  @Column(name = "name", nullable = false, length = MAX_NAME_LENGTH)
  private String name;

  public static <T extends IdentifiableDAO> Optional<String> getParentIdColumnName(
      Class<T> entityClass) {
    if (TableInfoDAO.class == entityClass
        || VolumeInfoDAO.class == entityClass
        || FunctionInfoDAO.class == entityClass
        || RegisteredModelInfoDAO.class == entityClass) {
      return Optional.of("schemaId");
    }
    if (SchemaInfoDAO.class == entityClass) {
      return Optional.of("catalogId");
    }
    return Optional.empty();
  }
}
