package io.unitycatalog.server.persist.knowledge;

import com.linecorp.armeria.server.ServiceRequestContext;
import io.netty.util.AttributeKey;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.utils.IdentityUtils;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.hibernate.Session;

/**
 * Page serving, the page read rule and filters against PageDAO alias {@code p}. The read rule is
 * for the current request's caller; the handler records whether it is a metastore admin first.
 */
public final class PageFilterQuery {
  private static final AttributeKey<Set<UUID>> CURATED_DOMAINS =
      AttributeKey.valueOf(PageFilterQuery.class, "curatedDomains");

  private PageFilterQuery() {}

  /** Installs the domains authorized for the current request before page transactions run. */
  public static void setCuratorDomains(Set<UUID> domains) {
    ServiceRequestContext ctx = ServiceRequestContext.currentOrNull();
    if (ctx != null) ctx.setAttr(CURATED_DOMAINS, Set.copyOf(domains));
  }

  public record Restriction(String where, Map<String, Object> params) {}

  /** Rejects an unknown page type before any record-kind or visibility short-circuit. */
  public static void validatePageType(String value) {
    if (value != null
        && !java.util.Set.of("DEFAULT", "CLASS", "PROPERTY", "RELATIONSHIP").contains(value)) {
      throw PageRepository.invalid("page_type must be CLASS, PROPERTY, RELATIONSHIP or DEFAULT");
    }
  }

  /**
   * The page read rule for the current caller, or empty for a metastore admin, who reads every
   * page. Anyone else reads pages in visible domains: published pages, their own drafts, and drafts
   * in domains they curate.
   */
  public static Optional<Restriction> readRule(Session session) {
    if (IdentityUtils.isRequestMetastoreAdmin()) return Optional.empty();
    String visibleDomain =
        "exists (select 1 from DomainDAO d where d.id = p.domainId and d.draft = false)";
    String email = IdentityUtils.findPrincipalEmailAddress();
    if (email == null) {
      return Optional.of(
          new Restriction("(" + visibleDomain + " and p.state = 'PUBLISHED')", Map.of()));
    }
    Set<UUID> curated = curatedDomainIds();
    String drafts = "p.state = 'DRAFT' and p.ownerId = :reader";
    Map<String, Object> params = new HashMap<>();
    params.put("reader", email);
    if (!curated.isEmpty()) {
      drafts += " or p.domainId in :curated";
      params.put("curated", curated);
    }
    return Optional.of(
        new Restriction(
            "(" + visibleDomain + " and (p.state = 'PUBLISHED' or (" + drafts + ")))", params));
  }

  /** Missing request authorization fails closed for curator-only drafts. */
  private static Set<UUID> curatedDomainIds() {
    ServiceRequestContext ctx = ServiceRequestContext.currentOrNull();
    if (ctx == null) return Set.of();
    Set<UUID> curated = ctx.attr(CURATED_DOMAINS);
    return curated == null ? Set.of() : curated;
  }

  /** Every stored page is served; visibility is checked separately. */
  public static String served() {
    return "1 = 1";
  }

  /** Returns the page restriction for the current caller. */
  public static Restriction of(Session session, Map<String, String> filter) {
    return of(session, filter, true);
  }

  /**
   * Returns the restriction to pages the caller may read; list and export callers include drafts.
   */
  public static Restriction of(Session session, Map<String, String> filter, boolean includeDrafts) {
    return of(session, filter, includeDrafts, false);
  }

  /** Returns a page-list restriction, including its typed reference filters. */
  public static Restriction of(
      Session session,
      Map<String, String> filter,
      boolean includeDrafts,
      boolean allowTypedReferenceFilters) {
    StringBuilder where =
        new StringBuilder((includeDrafts ? "" : "p.state = 'PUBLISHED' and ") + served());
    Map<String, Object> params = new HashMap<>();
    readRule(session)
        .ifPresent(
            rule -> {
              where.append(" and ").append(rule.where());
              params.putAll(rule.params());
            });
    filter.forEach(
        (field, value) -> {
          switch (field) {
            case "record_type" -> {
              if (!"PAGE".equals(value)) where.append(" and 1 = 0");
            }
            case "page_type" -> {
              validatePageType(value);
              params.put("pageType", value);
              where.append(" and p.pageType = :pageType");
            }
            case "origin", "destination", "applies_to" -> {
              if (!allowTypedReferenceFilters) {
                where.append(" and 1 = 0");
              } else {
                String id = value.startsWith("pages/") ? value.substring("pages/".length()) : value;
                var reference = AssetResolver.uuid(id);
                if (reference.isEmpty()
                    || session.find(
                            io.unitycatalog.server.persist.dao.PageDAO.class, reference.get())
                        == null
                    || PageRepository.readablePageIds(session, java.util.List.of(reference.get()))
                        .isEmpty()) {
                  where.append(" and 1 = 0");
                } else {
                  String attribute = field.equals("applies_to") ? "appliesTo" : field;
                  params.put(attribute, reference.get());
                  where.append(" and p.").append(attribute).append(" = :").append(attribute);
                }
              }
            }
            case "state" -> {
              if (!java.util.Set.of("DRAFT", "PUBLISHED").contains(value)) {
                throw PageRepository.invalid("Invalid state");
              }
              params.put("state", value);
              where.append(" and p.state = :state");
            }
            case "domain" -> {
              var domain =
                  DomainRepository.domainIdOrEmpty(value)
                      .flatMap(id -> DomainRepository.readableUuidOf(session, id));
              if (domain.isEmpty()) {
                where.append(" and 1 = 0");
              } else {
                params.put("domain", domain.get());
                where.append(" and p.domainId = :domain");
              }
            }
            default -> throw new IllegalArgumentException("Unknown page filter: " + field);
          }
        });
    return new Restriction(where.toString(), params);
  }
}
