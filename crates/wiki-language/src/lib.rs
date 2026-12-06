mod dictionaries;
mod index;
mod recommendation;
mod spelling;
mod tokenization;

pub use caseless::default_case_fold_str as casefold;
pub use index::{
    build_language_index_source_signature, delete_language_doc_tokens,
    ensure_language_token_index_current, ensure_language_token_tables,
    finalize_language_token_batch, language_doc_norms_need_refresh,
    language_token_index_needs_rebuild, rebuild_language_token_index, upsert_language_doc_tokens,
};
pub use recommendation::{RecommendationCache, RecommendationRequest, TAG_RECOMMEND_LIMIT};
pub use spelling::{
    SpellIssues, SpellSample, apply_korean_spell_autofix, apply_korean_spell_replacements,
    collect_korean_spell_issues, korean_spell_warning_message,
};
pub use tokenization::{
    TAG_RECOMMEND_MAX_CONTENT_ANALYSIS_CHARS, TAG_RECOMMEND_MAX_CONTENT_TOKENS,
    TAG_RECOMMEND_MAX_TITLE_ANALYSIS_CHARS, TAG_RECOMMEND_MAX_TITLE_TOKENS,
    TAG_RECOMMEND_MAX_TOKEN_LENGTH, TAG_RECOMMEND_MAX_TOKENS_PER_DOC, TokenCounters,
    choose_content_token_limit, compute_doc_token_counters, compute_tag_recommendation_idf,
    count_bounded_text_tokens, limit_tf_counter_adaptive,
    remove_korean_ending_stopwords_aggressively, remove_korean_stopwords_aggressively,
    singularize_token, strip_korean_ending_stopwords, tokenize_text,
};
