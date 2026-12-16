package io.unitycatalog.server.service.knowledge;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Ranks the records that contain every query term. Each term counts once, in its highest tier for
 * the record. Records with equal ranks keep the order of their first posting, so the caller orders
 * its postings to break ties, for example newest first.
 */
public final class KeywordRanker {
  private KeywordRanker() {}

  /**
   * Where a term matched: the title and synonyms, the description, tags and assets, or the body.
   */
  enum Tier {
    TITLE,
    DESCRIPTION,
    BODY;

    static Tier of(String field) {
      return switch (field) {
        case "title", "synonyms" -> TITLE;
        case "description", "tags", "asset" -> DESCRIPTION;
        case "body" -> BODY;
        default -> throw new IllegalArgumentException("Unknown knowledge term field: " + field);
      };
    }
  }

  /** One indexed term of a record, in the field it appeared in. */
  public record Posting(UUID recordId, String field, String term) {}

  /** A record's rank: the number of query terms in each tier, and the score they make. */
  public record Rank(
      UUID recordId,
      boolean exactAssetName,
      int titleTerms,
      int descriptionTerms,
      int bodyTerms,
      double score) {}

  /**
   * Returns the ranks of the records that contain every distinct query term, best first. A record
   * is ranked by an exact asset-name match, then its title, description and body term counts.
   *
   * @param exactAssetNameMatches the records whose linked asset's full name the query contains
   */
  public static List<Rank> rank(
      List<Posting> postings, List<String> queryTerms, Set<UUID> exactAssetNameMatches) {
    Set<String> terms = new LinkedHashSet<>(queryTerms);
    Map<UUID, Map<String, Tier>> bestTiers = new LinkedHashMap<>();
    for (Posting posting : postings) {
      if (terms.contains(posting.term())) {
        bestTiers
            .computeIfAbsent(posting.recordId(), id -> new HashMap<>())
            .merge(posting.term(), Tier.of(posting.field()), KeywordRanker::higher);
      }
    }
    List<Rank> ranks = new ArrayList<>();
    bestTiers.forEach(
        (recordId, tiers) -> {
          if (tiers.size() == terms.size()) {
            ranks.add(rankOf(recordId, tiers, exactAssetNameMatches.contains(recordId)));
          }
        });
    ranks.sort(
        (a, b) -> {
          int exact = Boolean.compare(b.exactAssetName(), a.exactAssetName());
          if (exact != 0) return exact;
          int title = Integer.compare(b.titleTerms(), a.titleTerms());
          if (title != 0) return title;
          int description = Integer.compare(b.descriptionTerms(), a.descriptionTerms());
          return description != 0 ? description : Integer.compare(b.bodyTerms(), a.bodyTerms());
        });
    return ranks;
  }

  private static Rank rankOf(UUID recordId, Map<String, Tier> tiers, boolean exact) {
    int[] counts = new int[Tier.values().length];
    tiers.values().forEach(tier -> counts[tier.ordinal()]++);
    double score =
        1000.0 * (exact ? 1 : 0)
            + 100 * counts[Tier.TITLE.ordinal()]
            + 10 * counts[Tier.DESCRIPTION.ordinal()]
            + counts[Tier.BODY.ordinal()];
    return new Rank(
        recordId,
        exact,
        counts[Tier.TITLE.ordinal()],
        counts[Tier.DESCRIPTION.ordinal()],
        counts[Tier.BODY.ordinal()],
        score);
  }

  private static Tier higher(Tier a, Tier b) {
    return a.ordinal() <= b.ordinal() ? a : b;
  }
}
