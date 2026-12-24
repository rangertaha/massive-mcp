//! Language analysis: words, similarity, readability and finance sentiment.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use std::vec::Vec; // the type; `Kind::Vec` is the value

use rust_stemmers::{Algorithm, Stemmer};

use crate::linalg::f;
use crate::sql::{Function, Kind::*, Val};

const G: &str = "text";

const STOP: &str = "a about after again all also am an and any are as at be because been before \
being between both but by can could did do does doing down during each few for from further had has \
have having he her here hers him his how i if in into is it its itself just me more most my no nor \
not now of off on once only or other our out over own same she should so some such than that the \
their them then there these they this those through to too under until up very was we were what when \
where which while who whom why will with would you your";

/// Finance words, written for this project. Weight 2 = strong.
const POSITIVE: &str = "accelerate achieve advance approval approve beat benefit best boost breakthrough \
bullish climb confident deliver efficient exceed expand expansion favorable gain grow growth \
improve improvement increase innovative jump lead momentum opportunity optimistic outpace \
outperform profit profitable progress promising rally rebound recover recovery resilient rise robust \
solid stable strength strengthen strong success successful surpass top upbeat upgrade upside win";
const STRONG_POSITIVE: &str = "blockbuster booming record skyrocket soar stellar surge";
const NEGATIVE: &str = "adverse allegation bearish breach challenge complaint concern cut \
decline decrease deficit delay disappoint disappointing disappointment dispute doubt downgrade drag drop fail failure \
fall fear fine halt headwind hurt impairment investigation lag \
lawsuit layoff litigation lose loss miss negative penalty pessimistic plunge pressure probe problem \
recall recession risk sink slide slow slowdown slump struggle suffer tumble uncertain uncertainty \
underperform unfavorable violation volatile warn warning weak weaken weakness worry worse worst";
const STRONG_NEGATIVE: &str = "bankrupt bankruptcy collapse crash crisis default fraud insolvency \
insolvent plummet scandal";
const NEGATION: &[&str] = &[
    "not", "no", "never", "without", "neither", "nor", "cannot", "isn't", "wasn't", "don't",
    "doesn't", "didn't", "won't", "aren't", "can't", "hasn't", "haven't", "couldn't",
];
const STRONGER: &[&str] = &["very", "sharply", "significantly", "strongly", "extremely", "highly"];
const WEAKER: &[&str] = &["slightly", "somewhat", "modestly", "marginally", "partly"];

static STOPWORDS: LazyLock<HashSet<&str>> = LazyLock::new(|| STOP.split_whitespace().collect());
static STEMMER: LazyLock<Stemmer> = LazyLock::new(|| Stemmer::create(Algorithm::English));
/// Stem -> weight, so that every form of a word counts.
static LEXICON: LazyLock<HashMap<String, f64>> = LazyLock::new(|| {
    [(POSITIVE, 1.0), (STRONG_POSITIVE, 2.0), (NEGATIVE, -1.0), (STRONG_NEGATIVE, -2.0)]
        .iter()
        .flat_map(|(l, w)| l.split_whitespace().map(move |x| (stem(x), *w)))
        .collect()
});

fn stem(w: &str) -> String {
    // irregular forms the stemmer doesn't know
    let w = match w {
        "fell" | "fallen" => "fall",
        "rose" | "risen" => "rise",
        "grew" | "grown" => "grow",
        "lost" => "lose",
        "won" => "win",
        "led" => "lead",
        "sank" | "sunk" => "sink",
        w => w,
    };
    STEMMER.stem(w).into_owned()
}

/// Lower-case words; apostrophes, and points inside numbers, are kept.
pub fn words(s: &str) -> Vec<String> {
    let s = s.to_lowercase().replace('\u{2019}', "'");
    let c: Vec<char> = s.chars().collect();
    let mut out = vec![];
    let mut w = String::new();
    for (i, x) in c.iter().enumerate() {
        let next = c.get(i + 1).copied().unwrap_or(' ');
        let prev = i.checked_sub(1).map_or(' ', |i| c[i]);
        let inside = match x {
            '\'' => prev.is_alphabetic() && next.is_alphabetic(),
            '.' | ',' => prev.is_ascii_digit() && next.is_ascii_digit(),
            x => x.is_alphanumeric(),
        };
        if inside {
            w.push(*x);
        } else if !w.is_empty() {
            out.push(std::mem::take(&mut w));
        }
    }
    if !w.is_empty() {
        out.push(w);
    }
    out
}

/// Weight of every sentiment word, after negation and emphasis.
fn scores(s: &str) -> Vec<(String, f64)> {
    let w = words(s);
    let mut out = vec![];
    for (i, x) in w.iter().enumerate() {
        let Some(k) = LEXICON.get(&stem(x)) else { continue };
        let mut k = *k;
        let before = &w[i.saturating_sub(3)..i];
        if before.iter().any(|b| NEGATION.contains(&b.as_str())) {
            k *= -0.75;
        }
        if let Some(b) = before.last() {
            if STRONGER.contains(&b.as_str()) {
                k *= 1.5;
            } else if WEAKER.contains(&b.as_str()) {
                k *= 0.5;
            }
        }
        out.push((x.clone(), k));
    }
    out
}

/// -1 (negative) to 1 (positive); 0 without sentiment words.
pub fn sentiment(s: &str) -> f64 {
    let t: f64 = scores(s).iter().map(|x| x.1).sum();
    t / (t * t + 4.0).sqrt()
}

fn sentences(s: &str) -> usize {
    s.split(['.', '!', '?']).filter(|x| x.chars().any(char::is_alphabetic)).count().max(1)
}

fn syllables(w: &str) -> usize {
    let vowel = |c: char| "aeiouy".contains(c);
    let c: Vec<char> = w.chars().collect();
    let n = (0..c.len()).filter(|i| vowel(c[*i]) && (*i == 0 || !vowel(c[*i - 1]))).count();
    let silent = w.ends_with('e') && !w.ends_with("le") && n > 1;
    (n - usize::from(silent)).max(1)
}

/// (words per sentence, syllables per word)
fn density(s: &str) -> Option<(f64, f64)> {
    let w: Vec<String> =
        words(s).into_iter().filter(|w| w.chars().any(char::is_alphabetic)).collect();
    let n = w.len() as f64;
    let syl: usize = w.iter().map(|w| syllables(w)).sum();
    (n > 0.0).then(|| (n / sentences(s) as f64, syl as f64 / n))
}

fn count(w: Vec<String>) -> HashMap<String, f64> {
    let mut m = HashMap::new();
    w.into_iter().for_each(|w| *m.entry(w).or_insert(0.0) += 1.0);
    m
}

fn num(x: f64) -> Option<Val> {
    Some(Val::Num(x))
}

pub const FUNCTIONS: &[Function] = &[
    f!(G, "tokens", ["text": Text], [], Texts, "Lower-case words", |a| Some(Val::Texts(words(a[0].text())))),
    f!(G, "keywords", ["text": Text], [], Texts, "Words without stop words such as `the`", |a| {
        Some(Val::Texts(words(a[0].text()).into_iter().filter(|w| !STOPWORDS.contains(w.as_str())).collect()))
    }),
    f!(G, "stems", ["text": Text], [], Texts, "Word stems without stop words: rising, rises -> rise", |a| {
        Some(Val::Texts(words(a[0].text()).iter().filter(|w| !STOPWORDS.contains(w.as_str())).map(|w| stem(w)).collect()))
    }),
    f!(G, "ngrams", ["text": Text, "n": Num], [2.0], Texts, "Groups of n consecutive words", |a| {
        let n = a[1].num();
        (1.0..=10.0).contains(&n).then(|| Val::Texts(words(a[0].text()).windows(n as usize).map(|w| w.join(" ")).collect()))
    }),
    f!(G, "word_count", ["text": Text], [], Num, "Number of words", |a| num(words(a[0].text()).len() as f64)),
    f!(G, "sentence_count", ["text": Text], [], Num, "Number of sentences", |a| num(sentences(a[0].text()) as f64)),
    f!(G, "lexical_diversity", ["text": Text], [], Num, "Different words / all words", |a| {
        let w = words(a[0].text());
        let n = w.len() as f64;
        num(w.into_iter().collect::<HashSet<_>>().len() as f64 / n)
    }),
    f!(G, "flesch_reading_ease", ["text": Text], [], Num, "Readability: 90 easy, 30 difficult (English)", |a| { let (s, w) = density(a[0].text())?; num(206.835 - 1.015 * s - 84.6 * w) }),
    f!(G, "flesch_kincaid_grade", ["text": Text], [], Num, "US school grade needed to read it (English)", |a| { let (s, w) = density(a[0].text())?; num(0.39 * s + 11.8 * w - 15.59) }),
    f!(G, "sentiment_score", ["text": Text], [], Num, "Finance sentiment, -1 to 1, from a word list with negation (English)", |a| num(sentiment(a[0].text()))),
    f!(G, "sentiment_label", ["text": Text], [], Text, "positive, neutral or negative", |a| {
        let s = sentiment(a[0].text());
        Some(Val::Text(if s > 0.2 { "positive" } else if s < -0.2 { "negative" } else { "neutral" }.into()))
    }),
    f!(G, "sentiment_words", ["text": Text], [], Texts, "The words behind sentiment_score, with + or -", |a| {
        Some(Val::Texts(scores(a[0].text()).into_iter().map(|(w, k)| format!("{}{w}", if k > 0.0 { '+' } else { '-' })).collect()))
    }),
    f!(G, "jaccard_similarity", ["a": Text, "b": Text], [], Num, "Shared words / all words, 0 to 1", |a| {
        let s = |i: usize| words(a[i].text()).into_iter().collect::<HashSet<_>>();
        let (x, y) = (s(0), s(1));
        num(x.intersection(&y).count() as f64 / x.union(&y).count() as f64)
    }),
    f!(G, "text_cosine", ["a": Text, "b": Text], [], Num, "Cosine similarity of the word counts, 0 to 1", |a| {
        let (x, y) = (count(words(a[0].text())), count(words(a[1].text())));
        let len = |m: &HashMap<String, f64>| m.values().map(|v| v * v).sum::<f64>().sqrt();
        num(x.iter().filter_map(|(w, n)| y.get(w).map(|m| n * m)).sum::<f64>() / (len(&x) * len(&y)))
    }),
    f!(G, "edit_similarity", ["a": Text, "b": Text], [], Num, "1 - edits needed / length", |a| num(strsim::normalized_levenshtein(a[0].text(), a[1].text()))),
    f!(G, "jaro_winkler", ["a": Text, "b": Text], [], Num, "Similarity of names, 0 to 1", |a| num(strsim::jaro_winkler(a[0].text(), a[1].text()))),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_keep_numbers_and_contractions() {
        assert_eq!(
            words("Q3 EPS: $1,234.50, isn\u{2019}t bad."),
            ["q3", "eps", "1,234.50", "isn't", "bad"]
        );
        assert!(words(" .,! ").is_empty());
    }

    #[test]
    fn sentiment_follows_the_news() {
        assert!(sentiment("Shares soared after profits beat estimates") > 0.5);
        assert!(sentiment("Stock plunges on fraud investigation, losses widen") < -0.5);
        assert!(sentiment("The company did not beat expectations") < 0.0);
        assert!(sentiment("sharply lower risk and a sharply weaker outlook") < 0.0);
        assert_eq!(sentiment("The annual meeting is on Tuesday"), 0.0);
        assert_eq!(sentiment(""), 0.0);
    }

    #[test]
    fn no_word_is_both_good_and_bad() {
        let set = |l: &str| l.split_whitespace().map(stem).collect::<HashSet<_>>();
        let good = &set(POSITIVE) | &set(STRONG_POSITIVE);
        let bad = &set(NEGATIVE) | &set(STRONG_NEGATIVE);
        assert_eq!(good.intersection(&bad).count(), 0);
    }

    #[test]
    fn readability() {
        let (easy, hard) = ("The cat sat. The dog ran.", "Institutional diversification necessitates considerable organizational reconfiguration.");
        assert!(density(easy).unwrap().1 < 1.1 && density(hard).unwrap().1 > 4.0);
        assert!(density("123").is_none());
    }
}
