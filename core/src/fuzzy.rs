//! Trigram candidates for optional fuzzy canonical resolution.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

// A short string contributes one padded gram. None cannot collide with any
// character, including a literal null.
type Gram = [Option<char>; 3];

#[derive(Debug, Default)]
pub struct NGramIndex {
    // Keep one copy of each URL and its number of distinct trigrams.
    urls: Vec<(Arc<str>, usize)>,
    seen: HashSet<Arc<str>>,
    postings: HashMap<Gram, Vec<usize>>,
}

impl NGramIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn build_from_urls<I: IntoIterator<Item = String>>(urls: I) -> Self {
        let mut idx = Self::new();
        for url in urls {
            idx.index(&url);
        }
        idx
    }

    pub fn index(&mut self, url: &str) {
        if self.seen.contains(url) {
            return;
        }
        let grams = Self::trigrams(url);
        let id = self.urls.len();
        let url: Arc<str> = Arc::from(url);
        self.seen.insert(Arc::clone(&url));
        self.urls.push((url, grams.len()));
        for gram in grams {
            self.postings.entry(gram).or_default().push(id);
        }
    }

    pub fn query(&self, query: &str, max_candidates: usize) -> Vec<(String, f64)> {
        if max_candidates == 0 || self.urls.is_empty() {
            return Vec::new();
        }
        let grams = Self::trigrams(query);
        let mut overlaps = vec![0usize; self.urls.len()];
        for gram in &grams {
            if let Some(ids) = self.postings.get(gram) {
                for &id in ids {
                    overlaps[id] += 1;
                }
            }
        }
        // Each posting includes an id at most once. Its overlap count is
        // the intersection size, so computing the union needs no new sets.
        let mut scored: Vec<(&str, f64)> = overlaps
            .into_iter()
            .enumerate()
            .filter(|(_, overlap)| *overlap != 0)
            .map(|(id, overlap)| {
                let (url, count) = &self.urls[id];
                let union = grams.len() + count - overlap;
                (url.as_ref(), overlap as f64 / union as f64)
            })
            .collect();
        let by_score =
            |a: &(&str, f64), b: &(&str, f64)| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(b.0));
        if scored.len() > max_candidates {
            scored.select_nth_unstable_by(max_candidates, by_score);
            scored.truncate(max_candidates);
        }
        scored.sort_unstable_by(by_score);
        scored
            .into_iter()
            .map(|(url, score)| (url.to_owned(), score))
            .collect()
    }

    fn trigrams(input: &str) -> HashSet<Gram> {
        let lower = input.to_lowercase();
        let mut chars = lower.chars();
        let mut first = chars.next();
        let mut second = chars.next();
        let mut grams = HashSet::with_capacity(lower.len().saturating_sub(2));
        for next in chars {
            grams.insert([first, second, Some(next)]);
            first = second;
            second = Some(next);
        }
        if grams.is_empty() {
            grams.insert([first, second, None]);
        }
        grams
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexes_unicode_and_short_inputs_by_character() {
        let mut index = NGramIndex::new();
        for value in ["urn:пример:Код", "é", "日本", "😀ab", ""] {
            index.index(value);
            assert_eq!(index.query(value, 1), [(value.to_owned(), 1.0)]);
        }
        assert_eq!(
            index.query("URN:ПРИМЕР:КОД", 1),
            [("urn:пример:Код".into(), 1.0)]
        );
        assert!(index.query("no-overlap", 0).is_empty());
    }

    #[test]
    fn distinct_grams_determine_jaccard_scores_and_ties_are_stable() {
        let mut index = NGramIndex::new();
        for value in ["abcf", "abcd", "abce", "abcf", "aaaaa", "aaabc"] {
            index.index(value);
        }
        let hits = index.query("ABCD", 10);
        assert_eq!(
            hits,
            [
                ("abcd".into(), 1.0),
                ("abce".into(), 1.0 / 3.0),
                ("abcf".into(), 1.0 / 3.0),
                ("aaabc".into(), 1.0 / 4.0),
            ]
        );
        assert_eq!(index.query("abcd", 2), hits[..2]);
        assert_eq!(
            index.query("aaaa", 2),
            [("aaaaa".into(), 1.0), ("aaabc".into(), 1.0 / 3.0)]
        );
        assert!(index.query("xyz", 100).is_empty());
    }
    #[test]
    fn top_results_match_a_direct_character_set_comparison() {
        fn grams(text: &str) -> HashSet<String> {
            let value = text.to_lowercase();
            let chars: Vec<_> = value.chars().collect();
            if chars.len() < 3 {
                return HashSet::from([value]);
            }
            chars.windows(3).map(|w| w.iter().collect()).collect()
        }

        let urls: Vec<_> = (0..100)
            .map(|id| format!("urn:пример:Код-{id:03}"))
            .collect();
        let index = NGramIndex::build_from_urls(urls.iter().rev().cloned());
        for query in ["urn:пример:Код-099", "URN:ПРИМЕР:Кд-081", "Код-", "novel"]
        {
            let query_grams = grams(query);
            let mut expected: Vec<_> = urls
                .iter()
                .filter_map(|url| {
                    let terms = grams(url);
                    let overlap = terms.intersection(&query_grams).count();
                    (overlap > 0).then(|| {
                        (
                            url.clone(),
                            overlap as f64 / terms.union(&query_grams).count() as f64,
                        )
                    })
                })
                .collect();
            expected.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            for limit in [0, 1, 7, 99, 100, 110] {
                assert_eq!(
                    index.query(query, limit),
                    expected[..limit.min(expected.len())]
                );
            }
        }
    }
}
