use crate::dictionaries::SPELL_REPLACEMENTS;
use aho_corasick::{AhoCorasick, Match};
use serde::Serialize;
use std::{collections::BTreeMap, fmt::Display, sync::LazyLock};

const SAMPLE_LIMIT: usize = 8;

static SPELL_AUTOMATON: LazyLock<(AhoCorasick, usize)> = LazyLock::new(|| {
    let automaton = AhoCorasick::new(SPELL_REPLACEMENTS.iter().map(|&(wrong, _)| wrong))
        .expect("valid Korean spelling dictionary");
    let max_length = SPELL_REPLACEMENTS
        .iter()
        .map(|&(wrong, _)| wrong.len())
        .max()
        .unwrap();
    (automaton, max_length)
});

fn visit_replacements(text: &str, mut emit: impl FnMut(Match, &'static str, &'static str)) {
    let (automaton, max_length) = &*SPELL_AUTOMATON;
    let mut cursor = 0;
    let mut pending = BTreeMap::<usize, Match>::new();

    let mut matches = automaton.find_overlapping_iter(text);
    loop {
        let next = matches.next();
        let safe_start = if let Some(found) = next {
            let (wrong, _) = SPELL_REPLACEMENTS[found.pattern().as_usize()];
            if found.start() < cursor
                || (matches!(wrong, "이 때" | "그 때") && text[found.end()..].starts_with('문'))
            {
                continue;
            }
            let previous = pending.entry(found.start()).or_insert(found);
            if found.len() > previous.len() {
                *previous = found;
            }
            let Some(start) = found.end().checked_sub(*max_length) else {
                continue;
            };
            start
        } else {
            usize::MAX
        };

        // Matches arrive in end order. Once all patterns could have ended by
        // this point, commit the leftmost match, prioritizing the longest at
        // the same offset. The pending window is bounded by dictionary length.
        while pending
            .first_key_value()
            .is_some_and(|(&start, _)| start <= safe_start)
        {
            let (start, selected) = pending.pop_first().unwrap();
            if start >= cursor {
                let (wrong, replacement) = SPELL_REPLACEMENTS[selected.pattern().as_usize()];
                emit(selected, wrong, replacement);
                cursor = selected.end();
            }
        }

        if next.is_none() {
            break;
        }
    }
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct SpellSample {
    pub field: &'static str,
    pub wrong: &'static str,
    pub replace: &'static str,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct SpellIssues {
    pub count: usize,
    pub samples: Vec<SpellSample>,
}

pub fn collect_korean_spell_issues(title: &str, content: &str) -> Option<SpellIssues> {
    let mut count = 0;
    let mut samples = Vec::new();
    for (field, text) in [("제목", title), ("본문", content)] {
        visit_replacements(text, |_, wrong, replace| {
            count += 1;
            if samples.len() < SAMPLE_LIMIT {
                let sample = SpellSample {
                    field,
                    wrong,
                    replace,
                };
                if !samples.contains(&sample) {
                    samples.push(sample);
                }
            }
        });
    }
    (count > 0).then_some(SpellIssues { count, samples })
}

pub fn apply_korean_spell_replacements(text: &str) -> String {
    let mut result = String::new();
    let mut cursor = 0;
    visit_replacements(text, |found, _, replacement| {
        if cursor == 0 {
            result.reserve(text.len());
        }
        result.push_str(&text[cursor..found.start()]);
        result.push_str(replacement);
        cursor = found.end();
    });
    result.push_str(&text[cursor..]);
    result
}

pub fn apply_korean_spell_autofix(title: &str, content: &str) -> (String, String) {
    let mut title = apply_korean_spell_replacements(title);
    let is_python_whitespace = |ch: char| ch.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&ch);
    let end = title.trim_end_matches(is_python_whitespace).len();
    let start = end - title[..end].trim_start_matches(is_python_whitespace).len();
    title.truncate(end);
    title.drain(..start);
    (title, apply_korean_spell_replacements(content))
}

pub fn korean_spell_warning_message(issue_count: impl Display) -> String {
    format!(
        "맞춤법 자동교정 후보 {issue_count}곳을 찾았습니다. 자동수정하고 저장하거나, 수정하지 않고 이대로 저장할 수 있습니다."
    )
}
