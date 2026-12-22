package io.unitycatalog.server.persist.dao;

import io.unitycatalog.control.model.User;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.Date;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;

@Entity
@Table(
    name = "uc_users",
    uniqueConstraints = {
      @UniqueConstraint(name = "uc_users_external_id_key", columnNames = "external_id"),
      @UniqueConstraint(name = "uc_users_email_key", columnNames = "email")
    })
// Lombok annotations
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@SuperBuilder
public class UserDAO extends IdentifiableDAO {
  @Column(name = "email")
  private String email;

  @Column(name = "external_id")
  private String externalId;

  @Column(name = "state")
  private String state;

  @Column(name = "created_at")
  private Date createdAt;

  @Column(name = "updated_at")
  private Date updatedAt;

  @Column(name = "picture_url")
  private String pictureUrl;

  /** When the email last changed, in epoch seconds; null if it never has. */
  @Column(name = "email_changed_epoch_second")
  private Long emailChangedEpochSecond;

  /**
   * The earliest issue time, in epoch seconds, of a token that may act as this user: a token issued
   * before the row was created or its email was last changed was issued for someone else.
   */
  public long tokenNotBeforeEpochSecond() {
    long createdAtEpochSecond = createdAt.getTime() / 1000;
    return emailChangedEpochSecond == null
        ? createdAtEpochSecond
        : Math.max(createdAtEpochSecond, emailChangedEpochSecond);
  }

  public static UserDAO from(User user) {
    return UserDAO.builder()
        .id(UUID.fromString(user.getId()))
        .name(user.getName())
        .email(user.getEmail())
        .externalId(user.getExternalId())
        .state(user.getState().name())
        .pictureUrl(user.getPictureUrl())
        .createdAt(new Date(user.getCreatedAt()))
        .updatedAt(user.getUpdatedAt() == null ? null : new Date(user.getUpdatedAt()))
        .build();
  }

  public User toUser() {
    return new User()
        .id(getId().toString())
        .name(getName())
        .email(getEmail())
        .externalId(getExternalId())
        .state(User.StateEnum.fromValue(getState()))
        .pictureUrl(getPictureUrl())
        .createdAt(getCreatedAt().getTime())
        .updatedAt(getUpdatedAt() == null ? null : getUpdatedAt().getTime());
  }
}
