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
import org.hibernate.annotations.ColumnDefault;

@Entity
@Table(
    name = "uc_users",
    uniqueConstraints = {
      @UniqueConstraint(name = "uc_users_external_id_key", columnNames = "external_id"),
      @UniqueConstraint(name = "uc_users_email_key", columnNames = "email"),
      @UniqueConstraint(
          name = "uc_users_link_issuer_link_claim_link_value_key",
          columnNames = {"link_issuer", "link_claim", "link_value"})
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

  @Column(name = "idp_name")
  private String idpName;

  @Column(name = "owner", nullable = false)
  @ColumnDefault("'admin'")
  private String owner;

  // The identity provider identity this row is linked to in external mode; see UserLink.
  @Column(name = "link_issuer")
  private String linkIssuer;

  @Column(name = "link_claim", length = 16)
  private String linkClaim;

  @Column(name = "link_value")
  private String linkValue;

  // The issuer this row is pinned to: a block with an issuer pattern links only the rows pinned to
  // the token's issuer. Unlike the link, it survives a reactivation.
  @Column(name = "pinned_issuer")
  private String pinnedIssuer;

  // When SCIM last reactivated the row, in epoch seconds: an instant, unlike a wall-clock
  // timestamp, so it compares with a token's iat in any JVM zone. A token issued before it can't
  // use the row.
  @Column(name = "reactivated_epoch_second")
  private Long reactivatedEpochSecond;

  public static UserDAO from(User user) {
    return UserDAO.builder()
        .id(UUID.fromString(user.getId()))
        .name(user.getName())
        .email(user.getEmail())
        .externalId(user.getExternalId())
        .state(user.getState().name())
        .pictureUrl(user.getPictureUrl())
        .idpName(user.getIdpName())
        .owner(user.getOwner())
        .pinnedIssuer(user.getIssuer())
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
        .idpName(getIdpName())
        .owner(getOwner())
        .issuer(getPinnedIssuer())
        .createdAt(getCreatedAt().getTime())
        .updatedAt(getUpdatedAt() == null ? null : getUpdatedAt().getTime());
  }
}
