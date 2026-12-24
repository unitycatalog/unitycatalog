package io.unitycatalog.server.service.knowledge;

import java.text.BreakIterator;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Normalizes and splits knowledge text into searchable terms. */
public final class KnowledgeTokenizer {
  private KnowledgeTokenizer() {}

  /** Returns index terms in first-appearance order, retaining duplicates for term frequency. */
  public static List<String> tokens(String text) {
    return tokenize(text, false);
  }

  /** Returns query terms in order; dashed compounds contribute only their parts. */
  public static List<String> queryTokens(String text) {
    return tokenize(text, true);
  }

  private static List<String> tokenize(String text, boolean query) {
    // Korean text uses the letter U+318D as an interpunct. Replace it before NFKC turns it into a
    // vowel that joins the words around it.
    String separated = text.replace('\u318D', ' '); // ㆍ
    String normalized =
        Normalizer.normalize(separated, Normalizer.Form.NFKC).toLowerCase(Locale.ROOT);
    BreakIterator words = BreakIterator.getWordInstance(Locale.ROOT);
    words.setText(normalized);
    List<String> result = new ArrayList<>();
    int start = words.first();
    for (int end = words.next(); end != BreakIterator.DONE; start = end, end = words.next()) {
      String word = normalized.substring(start, end);
      if (!word.codePoints().anyMatch(Character::isLetterOrDigit)) continue;
      boolean hasDash = word.matches(".*[-‐-―].*");
      boolean compound = hasDash || word.indexOf('.') >= 0 || word.indexOf('_') >= 0;
      if (!query || !hasDash) add(result, word);
      if (compound) {
        for (String part : word.split("[._\\-‐-―]+")) {
          if (part.codePoints().anyMatch(Character::isLetterOrDigit)) add(result, part);
        }
      }
    }
    return result;
  }

  private static void add(List<String> result, String term) {
    if (term.length() <= 128) result.add(term);
  }
}
