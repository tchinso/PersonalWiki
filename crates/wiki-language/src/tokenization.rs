use crate::dictionaries::{ENGLISH_STOPWORDS, KOREAN_ENDINGS, KOREAN_STOPWORDS};
use aho_corasick::{AhoCorasick, MatchKind};
use lru::LruCache;
use regex::Regex;
use std::{
    borrow::Cow, cell::RefCell, cmp::Reverse, collections::HashMap, num::NonZeroUsize,
    sync::LazyLock,
};

pub const TAG_RECOMMEND_MAX_TITLE_ANALYSIS_CHARS: usize = 16_384;
pub const TAG_RECOMMEND_MAX_TITLE_TOKENS: usize = 512;
pub const TAG_RECOMMEND_MAX_CONTENT_ANALYSIS_CHARS: usize = 1_000_000;
pub const TAG_RECOMMEND_MAX_CONTENT_TOKENS: usize = 20_000;
pub const TAG_RECOMMEND_MAX_TOKEN_LENGTH: usize = 256;
pub const TAG_RECOMMEND_MAX_TOKENS_PER_DOC: usize = 1024;
const MID_TOKENS_PER_DOC: usize = 768;
const MIN_TOKENS_PER_DOC: usize = 512;
const ADAPTIVE_MID_INDEX: usize = 299;
const ADAPTIVE_MAX_INDEX: usize = 399;
const ADAPTIVE_MIN_TF: u32 = 2;
const TOKEN_NORMALIZATION_CACHE_MAX_LENGTH: usize = 128;
const KOREAN_ENDING_MAX_STRIPS_FOR_LONG_TOKEN: usize = 16;

pub type Counter = HashMap<String, u32>;

#[derive(Debug)]
pub struct TokenCounters {
    pub title: Counter,
    pub content: Counter,
}

static ENGLISH_TOKEN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[A-Za-z0-9]{2,}").expect("valid ASCII token regex"));
static MARKDOWN_EMBED_IGNORE_SPAN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"!\[\[[^\]\r\n]*\]\]|!\[[^\]\r\n]*\]\([^\r\n)]*\)").expect("valid embed regex")
});
static GENERAL_STOPWORDS: LazyLock<AhoCorasick> = LazyLock::new(|| {
    AhoCorasick::builder()
        .match_kind(MatchKind::LeftmostLongest)
        .build(KOREAN_STOPWORDS)
        .expect("valid Korean dictionary")
});
static ENDINGS: LazyLock<HashMap<char, Vec<&'static str>>> = LazyLock::new(|| {
    let mut grouped: HashMap<char, Vec<_>> = HashMap::new();
    for &word in KOREAN_ENDINGS {
        grouped
            .entry(word.chars().next_back().unwrap())
            .or_default()
            .push(word);
    }
    for endings in grouped.values_mut() {
        endings.sort_unstable_by_key(|word| (Reverse(word.len()), *word));
    }
    grouped
});

thread_local! {
    // Cache small normalization results per worker. Only English forms with a
    // replacement suffix need allocation, and only a stem boundary is stored
    // for Korean forms. Oversized tokens never enter either cache.
    static ENGLISH_CACHE: RefCell<LruCache<Box<str>, Box<str>>> =
        RefCell::new(LruCache::new(NonZeroUsize::new(512).unwrap()));
    static KOREAN_CACHE: RefCell<LruCache<Box<str>, usize>> =
        RefCell::new(LruCache::new(NonZeroUsize::new(512).unwrap()));
}

pub fn singularize_token(token: &str) -> Cow<'_, str> {
    if !token.bytes().all(|byte| byte.is_ascii_alphabetic()) {
        return Cow::Borrowed(token);
    }
    if token.len() > 4 && token.ends_with("ies") {
        let replace = || {
            let mut result = String::with_capacity(token.len() - 2);
            result.push_str(&token[..token.len() - 3]);
            result.push('y');
            result
        };
        return Cow::Owned(if token.len() > TOKEN_NORMALIZATION_CACHE_MAX_LENGTH {
            replace()
        } else {
            ENGLISH_CACHE.with_borrow_mut(|cache| {
                if let Some(value) = cache.get(token) {
                    return value.to_string();
                }
                let value = replace();
                cache.put(token.into(), value.as_str().into());
                value
            })
        });
    }
    if token.len() > 4
        && ["sses", "xes", "zes", "ches", "shes", "uses"]
            .iter()
            .any(|suffix| token.ends_with(suffix))
    {
        return Cow::Borrowed(&token[..token.len() - 2]);
    }
    if token.len() > 3 && token.ends_with('s') && !token.ends_with("ss") {
        return Cow::Borrowed(&token[..token.len() - 1]);
    }
    Cow::Borrowed(token)
}

pub(crate) fn is_hangul(ch: char) -> bool {
    ('가'..='힣').contains(&ch)
}

pub fn remove_korean_stopwords_aggressively(text: &str) -> Cow<'_, str> {
    let mut matches = GENERAL_STOPWORDS.find_iter(text);
    let Some(first) = matches.next() else {
        return Cow::Borrowed(text);
    };
    let mut removed = String::with_capacity(text.len() - first.len());
    let mut cursor = 0;
    for entry in std::iter::once(first).chain(matches) {
        removed.push_str(&text[cursor..entry.start()]);
        cursor = entry.end();
    }
    removed.push_str(&text[cursor..]);
    Cow::Owned(removed)
}

fn stem_end(mut token: &str, max_strips: usize) -> usize {
    for _ in 0..max_strips {
        let Some(ending) = token
            .chars()
            .next_back()
            .and_then(|last| ENDINGS.get(&last))
            .and_then(|candidates| candidates.iter().find(|&&suffix| token.ends_with(suffix)))
        else {
            break;
        };
        token = &token[..token.len() - ending.len()];
    }
    token.len()
}

pub fn strip_korean_ending_stopwords(token: &str) -> &str {
    // All Hangul syllables use three UTF-8 bytes. ASCII/non-Hangul callers
    // still get the same 128-code-point cache cutoff as the reference.
    let oversized = token.len() > TOKEN_NORMALIZATION_CACHE_MAX_LENGTH * 3
        || (token.len() > TOKEN_NORMALIZATION_CACHE_MAX_LENGTH
            && token
                .chars()
                .nth(TOKEN_NORMALIZATION_CACHE_MAX_LENGTH)
                .is_some());
    let end = if oversized {
        stem_end(token, KOREAN_ENDING_MAX_STRIPS_FOR_LONG_TOKEN)
    } else {
        KOREAN_CACHE.with_borrow_mut(|cache| {
            if let Some(&end) = cache.get(token) {
                return end;
            }
            let end = stem_end(token, usize::MAX);
            cache.put(token.into(), end);
            end
        })
    };
    &token[..end]
}

static HANGUL_WORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[가-힣]+").expect("valid Hangul regex"));

pub fn remove_korean_ending_stopwords_aggressively(text: &str) -> String {
    HANGUL_WORD
        .replace_all(text, |entry: &regex::Captures<'_>| {
            strip_korean_ending_stopwords(entry.get(0).unwrap().as_str()).to_owned()
        })
        .into_owned()
}

fn lowercase(text: &str) -> Cow<'_, str> {
    if text.is_ascii() {
        if text.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(text.to_ascii_lowercase())
        } else {
            Cow::Borrowed(text)
        }
    } else if text.chars().any(char::is_uppercase) {
        Cow::Owned(text.to_lowercase())
    } else {
        Cow::Borrowed(text)
    }
}

fn visit_segment(segment: &str, token_limit: &mut usize, emit: &mut impl FnMut(&str)) {
    let lowered = lowercase(segment);
    for candidate in ENGLISH_TOKEN_RE.find_iter(&lowered) {
        let raw = candidate.as_str();
        if raw.len() > TAG_RECOMMEND_MAX_TOKEN_LENGTH {
            continue;
        }
        let token = singularize_token(raw);
        if (token.len() <= 4 && token.bytes().all(|byte| byte.is_ascii_digit()))
            || ENGLISH_STOPWORDS.binary_search(&token.as_ref()).is_ok()
        {
            continue;
        }
        emit(&token);
        *token_limit -= 1;
        if *token_limit == 0 {
            return;
        }
    }

    if !lowered.chars().any(is_hangul) {
        return;
    }
    let korean = remove_korean_stopwords_aggressively(&lowered);
    // Removing general words can join adjacent Hangul fragments. Only find
    // the contiguous words after that substitution, then emit their stems.
    for word in HANGUL_WORD.find_iter(&korean) {
        let stem = strip_korean_ending_stopwords(word.as_str());
        if (6..=TAG_RECOMMEND_MAX_TOKEN_LENGTH * 3).contains(&stem.len()) {
            emit(stem);
            *token_limit -= 1;
            if *token_limit == 0 {
                return;
            }
        }
    }
}

pub(crate) fn bounded_prefix(text: &str, max_chars: usize) -> &str {
    if text.len() <= max_chars {
        return text;
    }
    if text.is_ascii() {
        return &text[..max_chars];
    }
    match text.char_indices().nth(max_chars) {
        Some((end, _)) => &text[..end],
        None => text,
    }
}

fn visit_tokens(text: &str, max_chars: usize, mut token_limit: usize, mut emit: impl FnMut(&str)) {
    if token_limit == 0 || max_chars == 0 {
        return;
    }
    let text = bounded_prefix(text, max_chars);
    let mut cursor = 0;
    for embed in MARKDOWN_EMBED_IGNORE_SPAN_RE.find_iter(text) {
        visit_segment(&text[cursor..embed.start()], &mut token_limit, &mut emit);
        if token_limit == 0 {
            return;
        }
        cursor = embed.end();
    }
    visit_segment(&text[cursor..], &mut token_limit, &mut emit);
}

pub fn tokenize_text(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    visit_tokens(text, usize::MAX, usize::MAX, |token| {
        tokens.push(token.to_owned())
    });
    tokens
}

pub fn count_bounded_text_tokens(text: &str, max_chars: usize, max_tokens: usize) -> Counter {
    let mut counter = Counter::new();
    visit_tokens(text, max_chars, max_tokens, |token| {
        if let Some(tf) = counter.get_mut(token) {
            *tf += 1;
        } else {
            counter.insert(token.to_owned(), 1);
        }
    });
    counter
}

pub fn compute_tag_recommendation_idf(total_docs: i64, df: i64) -> f64 {
    if total_docs <= 0 {
        return 0.0;
    }
    let base = (((total_docs as f64) + 1.0) / ((df.max(0) as f64) + 1.0)).ln() + 1.0;
    base.powf(2.0)
}

pub(crate) fn ranked_items(counter: &Counter, limit: usize) -> Vec<(&str, u32)> {
    fn sort_key<'a>(&(token, tf, korean): &(&'a str, u32, bool)) -> (Reverse<u32>, bool, &'a str) {
        (Reverse(tf), !korean, token)
    }
    let mut items: Vec<_> = counter
        .iter()
        .map(|(token, &tf)| (token.as_str(), tf, token.chars().any(is_hangul)))
        .collect();
    // Select the prefix in linear time before sorting it. A lexical
    // tiebreaker makes the selected set independent of HashMap iteration.
    if items.len() > limit {
        items.select_nth_unstable_by_key(limit, sort_key);
        items.truncate(limit);
    }
    items.sort_unstable_by_key(sort_key);
    items
        .into_iter()
        .map(|(token, tf, _)| (token, tf))
        .collect()
}

fn adaptive_limit(ranked: &[(&str, u32)]) -> usize {
    if ranked
        .get(ADAPTIVE_MAX_INDEX)
        .is_some_and(|item| item.1 >= ADAPTIVE_MIN_TF)
    {
        TAG_RECOMMEND_MAX_TOKENS_PER_DOC
    } else if ranked
        .get(ADAPTIVE_MID_INDEX)
        .is_some_and(|item| item.1 >= ADAPTIVE_MIN_TF)
    {
        MID_TOKENS_PER_DOC
    } else {
        MIN_TOKENS_PER_DOC
    }
}

pub fn choose_content_token_limit(counter: &Counter) -> usize {
    adaptive_limit(&ranked_items(counter, TAG_RECOMMEND_MAX_TOKENS_PER_DOC))
}

pub fn limit_tf_counter_adaptive(mut counter: Counter) -> Counter {
    if counter.len() <= MIN_TOKENS_PER_DOC {
        return counter;
    }
    let ranked = ranked_items(&counter, TAG_RECOMMEND_MAX_TOKENS_PER_DOC);
    let limit = adaptive_limit(&ranked);
    if counter.len() > limit {
        let kept = ranked
            .into_iter()
            .take(limit)
            .map(|(token, tf)| (token.to_owned(), tf))
            .collect();
        counter = kept;
    }
    counter
}

pub fn compute_doc_token_counters(title: &str, content: &str) -> TokenCounters {
    TokenCounters {
        title: count_bounded_text_tokens(
            title,
            TAG_RECOMMEND_MAX_TITLE_ANALYSIS_CHARS,
            TAG_RECOMMEND_MAX_TITLE_TOKENS,
        ),
        content: limit_tf_counter_adaptive(count_bounded_text_tokens(
            content,
            TAG_RECOMMEND_MAX_CONTENT_ANALYSIS_CHARS,
            TAG_RECOMMEND_MAX_CONTENT_TOKENS,
        )),
    }
}
