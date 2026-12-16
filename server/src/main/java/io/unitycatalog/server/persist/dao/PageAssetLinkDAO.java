package io.unitycatalog.server.persist.dao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import java.util.Date;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(
    name = "uc_page_asset_links",
    indexes = {
      @Index(name = "idx_page_links_page", columnList = "page_id"),
      @Index(name = "idx_page_links_asset", columnList = "asset_uuid")
    })
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder
public class PageAssetLinkDAO {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "page_id", nullable = false)
  private UUID pageId;

  @Column(name = "category", nullable = false, length = 32)
  private String category;

  @Column(name = "asset_type", nullable = false, length = 32)
  private String assetType;

  @Column(name = "asset_scope_id", length = 64)
  private String assetScopeId;

  @Column(name = "asset_uuid")
  private UUID assetUuid;

  @Column(name = "asset_url", length = 2048)
  private String assetUrl;

  @Column(name = "create_time", nullable = false)
  private Date createTime;
}
