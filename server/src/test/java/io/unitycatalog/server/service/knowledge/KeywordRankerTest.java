package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.service.knowledge.KeywordRanker.Posting;
import io.unitycatalog.server.service.knowledge.KeywordRanker.Rank;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class KeywordRankerTest {
  private static final UUID A = UUID.fromString("00000000-0000-0000-0000-00000000000a");
  private static final UUID B = UUID.fromString("00000000-0000-0000-0000-00000000000b");

  @Test
  public void every_term_required() {
    List<Posting> postings =
        List.of(
            new Posting(A, "title", "net"),
            new Posting(A, "body", "revenue"),
            new Posting(B, "title", "net"));

    List<Rank> ranks = KeywordRanker.rank(postings, List.of("net", "revenue"), Set.of());

    assertThat(ranks).extracting(Rank::recordId).containsExactly(A);
  }

  @Test
  public void title_match_outranks_body_match() {
    List<Posting> postings = List.of(new Posting(B, "body", "net"), new Posting(A, "title", "net"));

    List<Rank> ranks = KeywordRanker.rank(postings, List.of("net"), Set.of());

    assertThat(ranks).extracting(Rank::recordId).containsExactly(A, B);
    assertThat(ranks.get(0).score()).isEqualTo(100.0);
    assertThat(ranks.get(1).score()).isEqualTo(1.0);
  }

  @Test
  public void exact_asset_name_ranks_highest() {
    List<Posting> postings =
        List.of(new Posting(A, "title", "orders"), new Posting(B, "body", "orders"));

    List<Rank> ranks = KeywordRanker.rank(postings, List.of("orders"), Set.of(B));

    assertThat(ranks).extracting(Rank::recordId).containsExactly(B, A);
    assertThat(ranks.get(0)).extracting(Rank::exactAssetName).isEqualTo(true);
    assertThat(ranks.get(0).score()).isEqualTo(1001.0);
  }

  @Test
  public void term_counts_once_in_best_tier() {
    List<Posting> postings =
        List.of(
            new Posting(A, "body", "net"),
            new Posting(A, "title", "net"),
            new Posting(A, "body", "revenue"),
            new Posting(A, "body", "revenue"));

    Rank rank = KeywordRanker.rank(postings, List.of("net", "revenue"), Set.of()).get(0);

    assertThat(rank.titleTerms()).isEqualTo(1);
    assertThat(rank.descriptionTerms()).isZero();
    assertThat(rank.bodyTerms()).isEqualTo(1);
    assertThat(rank.score()).isEqualTo(101.0);
  }

  @Test
  public void ties_newest_first_then_name() {
    // Equal ranks keep the order of the postings, which the caller sorts newest first, then by
    // name.
    List<Posting> postings = List.of(new Posting(B, "body", "net"), new Posting(A, "body", "net"));

    List<Rank> ranks = KeywordRanker.rank(postings, List.of("net"), Set.of());

    assertThat(ranks).extracting(Rank::recordId).containsExactly(B, A);
    assertThat(ranks).extracting(Rank::score).containsExactly(1.0, 1.0);
  }
}
