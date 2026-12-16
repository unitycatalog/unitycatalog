package io.unitycatalog.server.persist.dao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.Date;
import java.util.UUID;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.UuidGenerator;

/** A domain and its immutable free-form tag key binding. */
@Entity
@Table(
    name = "uc_domains",
    uniqueConstraints = {
      @UniqueConstraint(name = "uq_domains_domain_id", columnNames = "domain_id"),
      @UniqueConstraint(name = "uq_domains_tag_key", columnNames = "tag_key")
    })
@Getter
@Setter
@NoArgsConstructor
public class DomainDAO {
  @Id @UuidGenerator private UUID id;

  @Column(name = "domain_id", nullable = false, length = 63)
  private String domainId;

  @Column(name = "tag_key", nullable = false, length = 256)
  private String tagKey;

  @Column(name = "draft", nullable = false)
  private boolean draft;

  @Column(name = "icon_name", length = 64)
  private String iconName;

  @Column(name = "icon_color", length = 7)
  private String iconColor;

  @Column(name = "subtitle", length = 280)
  private String subtitle;

  @Column(name = "description", length = 4096)
  private String description;

  @Column(name = "create_time", nullable = false)
  private Date createTime;

  @Column(name = "update_time", nullable = false)
  private Date updateTime;
}
