use std::env;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, TimeZone, Utc};
use reqwest::blocking::Client;
use reqwest::header::REFERER;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::models::{
    DataSource, EndpointSnapshot, MarketOpportunityRow, MarketQuoteComparisonRow, OpportunityKind,
    SourceHealth, SourceHealthStatus, SourceLoadMode,
};

const DEFAULT_BASE_URL: &str = "https://aiprofit.uk";
const LOGIN_PATH: &str = "/login/";
const MATCHER_FILTERS_PATH: &str = "/api/preferences/matcher-filters/oddsmatcher/";
const EVENTS_CURRENT_PATH: &str = "/odds-gateway/events/current";
const AGGREGATES_PATH: &str = "/odds-gateway/aggregates";
const FREEZE_LEGS_PATH: &str = "/tools/api/freeze-legs/?hedge-types=all";
#[cfg(test)]
const FIXTURE_MATCHER_FILTERS: &str = r#"{
  "back_bookies": ["BET365", "SKYBET", "WILLIAM_HILL", "PADDY_POWER", "CORAL", "LADBROKES"],
  "back_odds_max": null,
  "back_odds_min": null,
  "best_price_only": true,
  "competition_slugs": [],
  "id": 1,
  "lay_bookies": [],
  "market_codes": [],
  "matcher_slug": "oddsmatcher",
  "max_time_from_now": 30080,
  "min_liquidity": null,
  "min_time_from_now": 0,
  "score_1_max": 999,
  "score_2_max": 999,
  "sort_by": "score_1"
}"#;
#[cfg(test)]
const FIXTURE_EVENTS: &str = r#"[
  {
    "active_competitors": [
      { "id": "8", "name": "Aston Villa" },
      { "id": "1378", "name": "Bologna" }
    ],
    "competition_slug": "uefa-europa-league",
    "id": 93434,
    "start": 1776366000
  },
  {
    "active_competitors": [
      { "id": "1363", "name": "Bristol City" },
      { "id": "1362", "name": "Norwich" }
    ],
    "competition_slug": "english-championship",
    "id": 93564,
    "start": 1776520800
  }
]"#;
#[cfg(test)]
const FIXTURE_AGGREGATES: &str = r#"[
  {
    "aggregation_type": "mb",
    "contracts": [
      {
        "additional_info": null,
        "bookie_code": "SMARKETS",
        "contract_param": "",
        "contract_type_code": "HOME",
        "each_way": false,
        "early_payout": null,
        "event_id": 93434,
        "ew_places": null,
        "ew_terms": null,
        "freeze": false,
        "id": 457433,
        "lay": true,
        "market_param": "",
        "market_type_code": "WINNER_3_WAY",
        "n_runners": 2,
        "odds_with_liquidity": {
          "liquidity": [26.47, 88.99],
          "odds": [1.73, 1.88]
        },
        "price_boost": false,
        "updated_timestamp": "Sun, 12 Apr 2026 21:13:10 GMT",
        "url": "https://smarkets.com/event/45004258/sport/football/uefa-europa-league/2026/04/16/19-00/aston-villa-vs-bologna"
      },
      {
        "additional_info": null,
        "bookie_code": "SKYBET",
        "contract_param": "",
        "contract_type_code": "HOME",
        "each_way": false,
        "early_payout": null,
        "event_id": 93434,
        "ew_places": null,
        "ew_terms": null,
        "freeze": true,
        "id": 526078,
        "lay": false,
        "market_param": "",
        "market_type_code": "WINNER_3_WAY",
        "n_runners": 2,
        "odds_with_liquidity": {
          "liquidity": null,
          "odds": [1.62]
        },
        "price_boost": false,
        "updated_timestamp": "Sun, 12 Apr 2026 20:04:10 GMT",
        "url": "https://skybet.com/odds/accafreeze/cpn-ZvPjBBIAACMANFoX%2Fcv%2Fhome?d=ZyJefREAAB4AstY9"
      }
    ],
    "double_win_prob": null,
    "event": {
      "active_competitors": [
        { "id": "8", "name": "Aston Villa" },
        { "id": "1378", "name": "Bologna" }
      ],
      "competition_slug": "uefa-europa-league",
      "id": 93434,
      "start": 1776366000
    },
    "id": 33039993,
    "price_index": 0,
    "primary_score": 109364,
    "secondary_score": 103584
  },
  {
    "aggregation_type": "mb",
    "contracts": [
      {
        "additional_info": null,
        "bookie_code": "SMARKETS",
        "contract_param": "",
        "contract_type_code": "HOME",
        "each_way": false,
        "early_payout": null,
        "event_id": 93524,
        "ew_places": null,
        "ew_terms": null,
        "freeze": false,
        "id": 499934,
        "lay": true,
        "market_param": "",
        "market_type_code": "WINNER_3_WAY",
        "n_runners": 2,
        "odds_with_liquidity": {
          "liquidity": [30.0, 30.0, 25.0],
          "odds": [1.94, 1.97, 2.08]
        },
        "price_boost": false,
        "updated_timestamp": "Sun, 12 Apr 2026 21:03:22 GMT",
        "url": "https://smarkets.com/event/45008911/sport/football/england-championship/2026/04/18/11-30/derby-county-vs-oxford-united"
      },
      {
        "additional_info": null,
        "bookie_code": "WILLIAM_HILL",
        "contract_param": "",
        "contract_type_code": "HOME",
        "each_way": false,
        "early_payout": null,
        "event_id": 93524,
        "ew_places": null,
        "ew_terms": null,
        "freeze": false,
        "id": 508174,
        "lay": false,
        "market_param": "",
        "market_type_code": "WINNER_3_WAY",
        "n_runners": 2,
        "odds_with_liquidity": {
          "liquidity": null,
          "odds": [1.8]
        },
        "price_boost": false,
        "updated_timestamp": "Sun, 12 Apr 2026 19:57:02 GMT",
        "url": "https://sports.williamhill.com/betting/en-gb/football/OB_EV39366672/derby-county-vs-oxford-united"
      }
    ],
    "double_win_prob": null,
    "event": {
      "active_competitors": [
        { "id": "1366", "name": "Derby" },
        { "id": "1369", "name": "Oxford Utd" }
      ],
      "competition_slug": "english-championship",
      "id": 93524,
      "start": 1776511800
    },
    "id": 27812345,
    "price_index": 0,
    "primary_score": 106000,
    "secondary_score": 101000
  }
]"#;
#[cfg(test)]
const FIXTURE_FREEZE_LEGS: &str = r#"[
  {
    "backOdds": 2.6,
    "contract": "Bristol City to win",
    "eventDescription": "Bristol City vs Norwich City",
    "eventId": 15956,
    "eventStartDateTime": "2026-04-18T14:00:00Z",
    "freeze": true,
    "frozen": false,
    "hedgeDetails": {
      "dutch": false,
      "hedgeBets": [
        {
          "betType": "lay",
          "bookies": [{ "display": "Smarkets", "value": "smarkets_lay" }],
          "contract": "Bristol City to score first",
          "market": "NEXT_TEAM_TO_SCORE",
          "odds": 2.339728591483388
        }
      ]
    },
    "placeholderPenaltyMultiplier": null,
    "market": "Full Time Result",
    "result": "unsettled",
    "unitRetention": 1.11124
  },
  {
    "backOdds": 3.1,
    "contract": "Metz to win",
    "eventDescription": "Metz vs Paris FC",
    "eventId": 15836,
    "eventStartDateTime": "2026-04-19T15:15:00Z",
    "freeze": true,
    "frozen": false,
    "hedgeDetails": {
      "dutch": false,
      "hedgeBets": [
        {
          "betType": "lay",
          "bookies": [{ "display": "Smarkets", "value": "smarkets_lay" }],
          "contract": "Metz to score first",
          "market": "NEXT_TEAM_TO_SCORE",
          "odds": 2.6399155227032733
        }
      ]
    },
    "placeholderPenaltyMultiplier": null,
    "market": "Full Time Result",
    "result": "unsettled",
    "unitRetention": 1.17428
  }
]"#;
const DEFAULT_BACK_BOOKIES: &[&str] = &[
    "BET365",
    "SKYBET",
    "WILLIAM_HILL",
    "PADDY_POWER",
    "CORAL",
    "LADBROKES",
];
const DEFAULT_LAY_BOOKIES: &[&str] = &["BETFAIR_EXCHANGE", "SMARKETS", "MATCHBOOK", "BETDAQ"];
const MAX_EVENT_IDS: usize = 150;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AiProfitDashboardSlice {
    pub health: SourceHealth,
    pub markets: Vec<MarketOpportunityRow>,
    pub endpoint_snapshots: Vec<EndpointSnapshot>,
}

#[derive(Debug, Clone)]
struct AiProfitCredentials {
    username: String,
    password: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitAuthTokens {
    access: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitMatcherFilters {
    #[serde(default)]
    matcher_slug: String,
    #[serde(default)]
    competition_slugs: Vec<String>,
    #[serde(default)]
    back_bookies: Vec<String>,
    back_odds_min: Option<f64>,
    back_odds_max: Option<f64>,
    min_liquidity: Option<f64>,
    #[serde(default)]
    lay_bookies: Vec<String>,
    #[serde(default)]
    market_codes: Vec<String>,
    #[serde(default)]
    sort_by: String,
    score_1_max: Option<i64>,
    score_2_max: Option<i64>,
    #[serde(default)]
    best_price_only: bool,
    min_time_from_now: Option<i64>,
    max_time_from_now: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitCompetitor {
    #[serde(default)]
    id: String,
    #[serde(default)]
    name: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitEvent {
    #[serde(default)]
    active_competitors: Vec<AiProfitCompetitor>,
    #[serde(default)]
    competition_slug: String,
    id: i64,
    start: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitOddsWithLiquidity {
    #[serde(default)]
    liquidity: Option<Vec<f64>>,
    #[serde(default)]
    odds: Vec<f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitContract {
    #[serde(default)]
    additional_info: Option<serde_json::Value>,
    #[serde(default)]
    bookie_code: String,
    #[serde(default)]
    contract_param: String,
    #[serde(default)]
    contract_type_code: String,
    #[serde(default)]
    each_way: bool,
    #[serde(default)]
    early_payout: Option<String>,
    #[serde(default)]
    event_id: i64,
    #[serde(default)]
    ew_places: Option<serde_json::Value>,
    #[serde(default)]
    ew_terms: Option<serde_json::Value>,
    #[serde(default)]
    freeze: bool,
    id: i64,
    #[serde(default)]
    lay: bool,
    #[serde(default)]
    market_param: String,
    #[serde(default)]
    market_type_code: String,
    #[serde(default)]
    n_runners: Option<i64>,
    odds_with_liquidity: AiProfitOddsWithLiquidity,
    #[serde(default)]
    price_boost: bool,
    #[serde(default)]
    updated_timestamp: String,
    #[serde(default)]
    url: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitAggregateRow {
    #[serde(default)]
    aggregation_type: String,
    #[serde(default)]
    contracts: Vec<AiProfitContract>,
    #[serde(default)]
    double_win_prob: Option<f64>,
    event: AiProfitEvent,
    id: i64,
    #[serde(default)]
    price_index: Option<usize>,
    #[serde(default)]
    primary_score: Option<f64>,
    #[serde(default)]
    secondary_score: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitHedgeBookie {
    #[serde(default)]
    display: String,
    #[serde(default)]
    value: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitHedgeBet {
    #[serde(default)]
    #[serde(rename = "betType")]
    bet_type: String,
    #[serde(default)]
    bookies: Vec<AiProfitHedgeBookie>,
    #[serde(default)]
    contract: String,
    #[serde(default)]
    market: String,
    odds: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
struct AiProfitHedgeDetails {
    #[serde(default)]
    dutch: bool,
    #[serde(default)]
    #[serde(rename = "hedgeBets")]
    hedge_bets: Vec<AiProfitHedgeBet>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct AiProfitFreezeLeg {
    #[serde(rename = "backOdds")]
    back_odds: Option<f64>,
    #[serde(default)]
    contract: String,
    #[serde(default)]
    #[serde(rename = "eventDescription")]
    event_description: String,
    #[serde(rename = "eventId")]
    event_id: i64,
    #[serde(default)]
    #[serde(rename = "eventStartDateTime")]
    event_start_date_time: String,
    #[serde(default)]
    freeze: bool,
    #[serde(default)]
    frozen: bool,
    #[serde(default)]
    #[serde(rename = "hedgeDetails")]
    hedge_details: AiProfitHedgeDetails,
    #[serde(default)]
    market: String,
    #[serde(default)]
    #[serde(rename = "placeholderPenaltyMultiplier")]
    placeholder_penalty_multiplier: Option<f64>,
    #[serde(default)]
    result: String,
    #[serde(rename = "unitRetention")]
    unit_retention: Option<f64>,
}

pub fn load_dashboard_slice() -> Result<AiProfitDashboardSlice> {
    let Some(credentials) = credentials_from_env() else {
        return Ok(empty_slice(
            SourceHealthStatus::Degraded,
            "No AiProfit credentials configured - source unavailable".to_string(),
        ));
    };

    let client = build_client()?;
    fetch_live_slice(&client, &credentials).or_else(|error| {
        Ok(empty_slice(
            SourceHealthStatus::Error,
            format!("Live AiProfit fetch failed: {error}"),
        ))
    })
}

fn build_client() -> Result<Client> {
    Client::builder()
        .cookie_store(true)
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(20))
        .build()
        .context("failed to build AiProfit client")
}

fn credentials_from_env() -> Option<AiProfitCredentials> {
    let username = env::var("SABISABI_AIPROFIT_USERNAME")
        .ok()
        .or_else(|| env::var("AIPROFIT_USERNAME").ok())
        .or_else(|| env::var("AIPROFT_USERNAME").ok())
        .or_else(|| {
            crate::load_env_value_from_dotenv_candidates(&[
                "SABISABI_AIPROFIT_USERNAME",
                "AIPROFIT_USERNAME",
                "AIPROFT_USERNAME",
            ])
        })
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let password = env::var("SABISABI_AIPROFIT_PASSWORD")
        .ok()
        .or_else(|| env::var("AIPROFIT_PASSWORD").ok())
        .or_else(|| {
            crate::load_env_value_from_dotenv_candidates(&[
                "SABISABI_AIPROFIT_PASSWORD",
                "AIPROFIT_PASSWORD",
            ])
        })
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());

    Some(AiProfitCredentials {
        username: username?,
        password: password?,
    })
}

fn empty_slice(status: SourceHealthStatus, detail: String) -> AiProfitDashboardSlice {
    AiProfitDashboardSlice {
        health: SourceHealth {
            source: DataSource::aiprofit(),
            mode: SourceLoadMode::Live,
            status,
            detail,
            refreshed_at: String::new(),
            latency_ms: None,
            requests_remaining: None,
            requests_limit: None,
            rate_limit_reset_at: None,
        },
        markets: Vec::new(),
        endpoint_snapshots: Vec::new(),
    }
}

fn fetch_live_slice(
    client: &Client,
    credentials: &AiProfitCredentials,
) -> Result<AiProfitDashboardSlice> {
    let started_at = Instant::now();
    let base_url = env::var("SABISABI_AIPROFIT_BASE_URL")
        .ok()
        .or_else(|| env::var("AIPROFIT_BASE_URL").ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| String::from(DEFAULT_BASE_URL));
    let login_url = format!("{}{}", base_url.trim_end_matches('/'), LOGIN_PATH);
    let login_page = client
        .get(&login_url)
        .send()
        .with_context(|| format!("failed to request {login_url}"))?;
    let login_status = login_page.status();
    if !login_status.is_success() {
        return Err(anyhow!("{} returned {}", login_url, login_status));
    }
    let login_html = login_page
        .text()
        .context("failed to decode AiProfit login page html")?;
    let csrf_token = extract_csrf_token(&login_html)?;

    let login_response = client
        .post(&login_url)
        .header(REFERER, &login_url)
        .form(&[
            ("csrfmiddlewaretoken", csrf_token.as_str()),
            ("username", credentials.username.as_str()),
            ("password", credentials.password.as_str()),
        ])
        .send()
        .with_context(|| format!("failed to submit login form to {login_url}"))?;
    let final_url = login_response.url().to_string();
    if !final_url.contains("/app/") {
        return Err(anyhow!("login failed; final url was {final_url}"));
    }

    let tokens: AiProfitAuthTokens = client
        .post(format!(
            "{}/api/auth/token/",
            base_url.trim_end_matches('/')
        ))
        .header(REFERER, &final_url)
        .header("X-CSRFToken", csrf_token.as_str())
        .send()
        .context("failed to bootstrap AiProfit bearer token")?
        .error_for_status()
        .context("AiProfit token bootstrap failed")?
        .json()
        .context("failed to decode AiProfit token bootstrap response")?;

    let matcher_filters_url = format!("{}{}", base_url.trim_end_matches('/'), MATCHER_FILTERS_PATH);
    let (matcher_filters, matcher_filters_payload): (AiProfitMatcherFilters, serde_json::Value) =
        request_json(
            client,
            "GET",
            &matcher_filters_url,
            &tokens.access,
            &csrf_token,
            &format!("{}/tools/oddsmatcher/", base_url.trim_end_matches('/')),
            None,
        )?;

    let events_url = format!("{}{}", base_url.trim_end_matches('/'), EVENTS_CURRENT_PATH);
    let (events, events_payload): (Vec<AiProfitEvent>, serde_json::Value) = request_json(
        client,
        "GET",
        &events_url,
        &tokens.access,
        &csrf_token,
        &format!("{}/tools/oddsmatcher/", base_url.trim_end_matches('/')),
        None,
    )?;
    if events.is_empty() {
        return Err(anyhow!("AiProfit returned zero current events"));
    }

    let aggregate_body = build_aggregate_request_body(&matcher_filters, &events);
    let aggregates_url = format!("{}{}", base_url.trim_end_matches('/'), AGGREGATES_PATH);
    let (aggregates, aggregates_payload): (Vec<AiProfitAggregateRow>, serde_json::Value) =
        request_json(
            client,
            "POST",
            &aggregates_url,
            &tokens.access,
            &csrf_token,
            &format!("{}/tools/oddsmatcher/", base_url.trim_end_matches('/')),
            Some(aggregate_body.clone()),
        )?;

    let freeze_url = format!("{}{}", base_url.trim_end_matches('/'), FREEZE_LEGS_PATH);
    let (freeze_legs, freeze_payload): (Vec<AiProfitFreezeLeg>, serde_json::Value) = request_json(
        client,
        "GET",
        &freeze_url,
        &tokens.access,
        &csrf_token,
        &format!(
            "{}/tools/freeze-matcher/instance/new/",
            base_url.trim_end_matches('/')
        ),
        None,
    )?;

    let refreshed_at = Utc::now().to_rfc3339();
    let mut markets = build_aggregate_market_rows(&aggregates);
    markets.extend(build_freeze_market_rows(&freeze_legs, &refreshed_at));

    Ok(AiProfitDashboardSlice {
        health: SourceHealth {
            source: DataSource::aiprofit(),
            mode: SourceLoadMode::Live,
            status: SourceHealthStatus::Ready,
            detail: format!(
                "Loaded live AiProfit data: {} events, {} oddsmatcher rows, {} freeze rows.",
                events.len(),
                aggregates.len(),
                freeze_legs.len()
            ),
            refreshed_at: refreshed_at.clone(),
            latency_ms: Some(started_at.elapsed().as_millis() as i64),
            requests_remaining: None,
            requests_limit: None,
            rate_limit_reset_at: None,
        },
        markets,
        endpoint_snapshots: vec![
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("matcher_filters"),
                requested_url: matcher_filters_url,
                capture_mode: SourceLoadMode::Live,
                payload: matcher_filters_payload,
                captured_at: refreshed_at.clone(),
            },
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("events_current"),
                requested_url: events_url,
                capture_mode: SourceLoadMode::Live,
                payload: events_payload,
                captured_at: refreshed_at.clone(),
            },
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("aggregates"),
                requested_url: aggregates_url,
                capture_mode: SourceLoadMode::Live,
                payload: json!({
                    "request": aggregate_body,
                    "response": aggregates_payload,
                }),
                captured_at: refreshed_at.clone(),
            },
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("freeze_legs"),
                requested_url: freeze_url,
                capture_mode: SourceLoadMode::Live,
                payload: freeze_payload,
                captured_at: refreshed_at,
            },
        ],
    })
}

fn request_json<T>(
    client: &Client,
    method: &str,
    url: &str,
    bearer_token: &str,
    csrf_token: &str,
    referer: &str,
    json_body: Option<serde_json::Value>,
) -> Result<(T, serde_json::Value)>
where
    T: for<'de> Deserialize<'de>,
{
    let mut request = match method {
        "POST" => client.post(url),
        "GET" => client.get(url),
        other => return Err(anyhow!("unsupported AiProfit request method {other}")),
    }
    .bearer_auth(bearer_token)
    .header("X-CSRFToken", csrf_token)
    .header(REFERER, referer);

    if let Some(body) = json_body {
        request = request.json(&body);
    }

    let payload = request
        .send()
        .with_context(|| format!("failed to request {url}"))?
        .error_for_status()
        .with_context(|| format!("AiProfit returned error status for {url}"))?
        .json::<serde_json::Value>()
        .with_context(|| format!("failed to decode raw payload for {url}"))?;
    let typed = serde_json::from_value(payload.clone())
        .with_context(|| format!("failed to decode typed payload for {url}"))?;
    Ok((typed, payload))
}

fn build_aggregate_request_body(
    matcher_filters: &AiProfitMatcherFilters,
    events: &[AiProfitEvent],
) -> serde_json::Value {
    let back_bookies = if matcher_filters.back_bookies.is_empty() {
        DEFAULT_BACK_BOOKIES
            .iter()
            .map(|value| String::from(*value))
            .collect::<Vec<_>>()
    } else {
        matcher_filters.back_bookies.clone()
    };
    let lay_bookies = if matcher_filters.lay_bookies.is_empty() {
        DEFAULT_LAY_BOOKIES
            .iter()
            .map(|value| String::from(*value))
            .collect::<Vec<_>>()
    } else {
        matcher_filters.lay_bookies.clone()
    };
    let event_ids = events
        .iter()
        .take(MAX_EVENT_IDS)
        .map(|event| event.id)
        .collect::<Vec<_>>();
    let market_codes = if matcher_filters.market_codes.is_empty() {
        serde_json::Value::Null
    } else {
        json!(matcher_filters.market_codes)
    };

    json!({
        "aggregation_type": "mb",
        "back_bookies": back_bookies,
        "back_odds_min": matcher_filters.back_odds_min,
        "back_odds_max": matcher_filters.back_odds_max,
        "min_liquidity": matcher_filters.min_liquidity,
        "event_ids": event_ids,
        "lay_bookies": lay_bookies,
        "market_codes": market_codes,
        "sort_by": non_empty_or(&matcher_filters.sort_by, "score_1"),
        "score_1_max": matcher_filters.score_1_max.unwrap_or(999),
        "score_2_max": matcher_filters.score_2_max.unwrap_or(999),
    })
}

fn build_aggregate_market_rows(rows: &[AiProfitAggregateRow]) -> Vec<MarketOpportunityRow> {
    rows.iter().map(build_aggregate_market_row).collect()
}

fn build_aggregate_market_row(row: &AiProfitAggregateRow) -> MarketOpportunityRow {
    let event_name = event_name_from_competitors(&row.event);
    let competition_name = humanize_slug(&row.event.competition_slug);
    let sport = infer_sport(
        &row.event.competition_slug,
        row.event.active_competitors.len(),
        &event_name,
    );
    let start_time = row
        .event
        .start
        .and_then(timestamp_to_rfc3339)
        .unwrap_or_default();
    let updated_at = row
        .contracts
        .iter()
        .filter_map(|contract| parse_http_datetime(&contract.updated_timestamp))
        .max()
        .map(|timestamp| timestamp.to_rfc3339())
        .unwrap_or_else(|| start_time.clone());
    let primary_contract = row
        .contracts
        .iter()
        .find(|contract| !contract.lay)
        .or_else(|| row.contracts.first());
    let secondary_contract = row
        .contracts
        .iter()
        .find(|contract| contract.lay)
        .or_else(|| row.contracts.get(1));
    let market_name = primary_contract
        .map(|contract| market_name_from_contract(contract))
        .unwrap_or_else(|| String::from("AiProfit Market"));
    let selection_name = primary_contract
        .map(|contract| selection_name_for_contract(&row.event, contract))
        .unwrap_or_else(|| event_name.clone());
    let venue = primary_contract
        .map(|contract| contract.bookie_code.clone())
        .unwrap_or_else(|| String::from("aiprofit"));
    let secondary_venue = secondary_contract
        .map(|contract| contract.bookie_code.clone())
        .unwrap_or_default();
    let price = primary_contract.and_then(|contract| contract_price(contract, row.price_index));
    let secondary_price =
        secondary_contract.and_then(|contract| contract_price(contract, row.price_index));
    let liquidity = secondary_contract
        .and_then(|contract| contract_liquidity(contract, row.price_index))
        .or_else(|| {
            primary_contract.and_then(|contract| contract_liquidity(contract, row.price_index))
        });
    let route = primary_contract
        .map(|contract| contract.url.clone())
        .or_else(|| row.contracts.first().map(|contract| contract.url.clone()))
        .unwrap_or_default();

    MarketOpportunityRow {
        source: DataSource::aiprofit(),
        kind: OpportunityKind::Market,
        id: format!("aiprofit:aggregate:{}", row.id),
        sport,
        competition_name,
        event_id: row.event.id.to_string(),
        event_name,
        market_name,
        selection_name,
        secondary_selection_name: secondary_contract
            .map(|contract| selection_name_for_contract(&row.event, contract))
            .unwrap_or_default(),
        venue,
        secondary_venue,
        price,
        secondary_price,
        fair_price: None,
        liquidity,
        edge_percent: None,
        arbitrage_margin: None,
        stake_hint: None,
        start_time,
        updated_at,
        event_url: route.clone(),
        deep_link_url: route,
        is_live: false,
        quotes: row
            .contracts
            .iter()
            .map(|contract| build_aggregate_quote_row(row, contract))
            .collect(),
        notes: aggregate_notes(row),
        raw_data: serde_json::to_value(row).unwrap_or_default(),
    }
}

fn build_aggregate_quote_row(
    row: &AiProfitAggregateRow,
    contract: &AiProfitContract,
) -> MarketQuoteComparisonRow {
    MarketQuoteComparisonRow {
        source: DataSource::aiprofit(),
        event_id: row.event.id.to_string(),
        market_id: format!(
            "{}:{}:{}",
            row.event.id, contract.market_type_code, contract.market_param
        ),
        selection_id: format!(
            "{}:{}:{}",
            contract.market_type_code, contract.contract_type_code, contract.contract_param
        ),
        event_name: event_name_from_competitors(&row.event),
        market_name: market_name_from_contract(contract),
        selection_name: selection_name_for_contract(&row.event, contract),
        side: if contract.lay {
            String::from("lay")
        } else {
            String::from("back")
        },
        venue: contract.bookie_code.clone(),
        price: contract_price(contract, row.price_index),
        fair_price: None,
        liquidity: contract_liquidity(contract, row.price_index),
        event_url: contract.url.clone(),
        deep_link_url: contract.url.clone(),
        updated_at: parse_http_datetime(&contract.updated_timestamp)
            .map(|timestamp| timestamp.to_rfc3339())
            .unwrap_or_default(),
        is_live: false,
        is_sharp: contract.lay,
        notes: contract_notes(contract),
        raw_data: serde_json::to_value(contract).unwrap_or_default(),
    }
}

fn build_freeze_market_rows(
    rows: &[AiProfitFreezeLeg],
    refreshed_at: &str,
) -> Vec<MarketOpportunityRow> {
    rows.iter()
        .map(|row| build_freeze_market_row(row, refreshed_at))
        .collect()
}

fn build_freeze_market_row(row: &AiProfitFreezeLeg, refreshed_at: &str) -> MarketOpportunityRow {
    let event_name = row.event_description.clone();
    let market_name = non_empty_or(&row.market, "Freeze Leg");
    let primary_hedge = row.hedge_details.hedge_bets.first();
    let secondary_venue = primary_hedge.map(hedge_venue).unwrap_or_default();
    let venue = if row.freeze {
        String::from("acca_freeze")
    } else {
        String::from("back")
    };
    let competition_name = String::new();
    let sport = infer_sport("", 2, &event_name);

    let mut quotes = vec![MarketQuoteComparisonRow {
        source: DataSource::aiprofit(),
        event_id: row.event_id.to_string(),
        market_id: format!(
            "freeze:{}:{}",
            row.event_id,
            normalize_id_fragment(&market_name)
        ),
        selection_id: format!(
            "freeze:{}:{}",
            row.event_id,
            normalize_id_fragment(&row.contract)
        ),
        event_name: event_name.clone(),
        market_name: market_name.clone(),
        selection_name: row.contract.clone(),
        side: String::from("back"),
        venue: venue.clone(),
        price: row.back_odds,
        fair_price: None,
        liquidity: None,
        event_url: String::new(),
        deep_link_url: String::new(),
        updated_at: refreshed_at.to_string(),
        is_live: false,
        is_sharp: false,
        notes: freeze_notes(row),
        raw_data: serde_json::to_value(row).unwrap_or_default(),
    }];
    quotes.extend(
        primary_hedge
            .into_iter()
            .map(|hedge_bet| MarketQuoteComparisonRow {
                source: DataSource::aiprofit(),
                event_id: row.event_id.to_string(),
                market_id: format!(
                    "freeze-hedge:{}:{}",
                    row.event_id,
                    normalize_id_fragment(&hedge_bet.market)
                ),
                selection_id: format!(
                    "freeze-hedge:{}:{}",
                    row.event_id,
                    normalize_id_fragment(&hedge_bet.contract)
                ),
                event_name: event_name.clone(),
                market_name: humanize_slug(&hedge_bet.market),
                selection_name: hedge_bet.contract.clone(),
                side: hedge_bet.bet_type.clone(),
                venue: hedge_venue(hedge_bet),
                price: hedge_bet.odds,
                fair_price: None,
                liquidity: None,
                event_url: String::new(),
                deep_link_url: String::new(),
                updated_at: refreshed_at.to_string(),
                is_live: false,
                is_sharp: hedge_bet.bet_type.eq_ignore_ascii_case("lay"),
                notes: hedge_notes(hedge_bet),
                raw_data: serde_json::to_value(hedge_bet).unwrap_or_default(),
            }),
    );

    MarketOpportunityRow {
        source: DataSource::aiprofit(),
        kind: OpportunityKind::Market,
        id: format!("aiprofit:freeze:{}", row.event_id),
        sport,
        competition_name,
        event_id: row.event_id.to_string(),
        event_name,
        market_name,
        selection_name: row.contract.clone(),
        secondary_selection_name: primary_hedge
            .map(|hedge_bet| hedge_bet.contract.clone())
            .unwrap_or_default(),
        venue,
        secondary_venue,
        price: row.back_odds,
        secondary_price: primary_hedge.and_then(|hedge_bet| hedge_bet.odds),
        fair_price: None,
        liquidity: None,
        edge_percent: None,
        arbitrage_margin: None,
        stake_hint: row.unit_retention,
        start_time: row.event_start_date_time.clone(),
        updated_at: refreshed_at.to_string(),
        event_url: String::new(),
        deep_link_url: String::new(),
        is_live: false,
        quotes,
        notes: freeze_notes(row),
        raw_data: serde_json::to_value(row).unwrap_or_default(),
    }
}

fn extract_csrf_token(html: &str) -> Result<String> {
    let marker = "name=\"csrfmiddlewaretoken\"";
    let marker_index = html
        .find(marker)
        .context("failed to find csrfmiddlewaretoken input on AiProfit login page")?;
    let value_marker = "value=\"";
    let value_start = html[marker_index..]
        .find(value_marker)
        .map(|offset| marker_index + offset + value_marker.len())
        .context("failed to find csrf token value on AiProfit login page")?;
    let value_end = html[value_start..]
        .find('"')
        .map(|offset| value_start + offset)
        .context("failed to terminate csrf token value on AiProfit login page")?;
    Ok(html[value_start..value_end].to_string())
}

fn event_name_from_competitors(event: &AiProfitEvent) -> String {
    let names = event
        .active_competitors
        .iter()
        .map(|competitor| competitor.name.as_str())
        .filter(|name| !name.trim().is_empty())
        .collect::<Vec<_>>();
    match names.as_slice() {
        [home, away] => format!("{home} vs {away}"),
        [] => format!("Event {}", event.id),
        _ => names.join(" / "),
    }
}

fn market_name_from_contract(contract: &AiProfitContract) -> String {
    let base = humanize_slug(&contract.market_type_code);
    if contract.market_param.trim().is_empty() {
        base
    } else {
        format!("{base} {}", contract.market_param.trim())
    }
}

fn selection_name_for_contract(event: &AiProfitEvent, contract: &AiProfitContract) -> String {
    match contract
        .contract_type_code
        .trim()
        .to_ascii_uppercase()
        .as_str()
    {
        "HOME" => event
            .active_competitors
            .first()
            .map(|competitor| competitor.name.clone())
            .unwrap_or_else(|| String::from("Home")),
        "AWAY" => event
            .active_competitors
            .get(1)
            .map(|competitor| competitor.name.clone())
            .unwrap_or_else(|| String::from("Away")),
        "DRAW" => String::from("Draw"),
        other if !contract.contract_param.trim().is_empty() => {
            format!(
                "{} {}",
                humanize_slug(other),
                contract.contract_param.trim()
            )
        }
        other => humanize_slug(other),
    }
}

fn contract_price(contract: &AiProfitContract, price_index: Option<usize>) -> Option<f64> {
    contract
        .odds_with_liquidity
        .odds
        .get(price_index.unwrap_or(0))
        .copied()
        .or_else(|| contract.odds_with_liquidity.odds.first().copied())
}

fn contract_liquidity(contract: &AiProfitContract, price_index: Option<usize>) -> Option<f64> {
    contract
        .odds_with_liquidity
        .liquidity
        .as_ref()
        .and_then(|liquidity| liquidity.get(price_index.unwrap_or(0)).copied())
        .or_else(|| {
            contract
                .odds_with_liquidity
                .liquidity
                .as_ref()
                .and_then(|liquidity| liquidity.first().copied())
        })
}

fn aggregate_notes(row: &AiProfitAggregateRow) -> Vec<String> {
    let mut notes = vec![format!(
        "aggregation_type={}",
        non_empty_or(&row.aggregation_type, "unknown")
    )];
    if let Some(score) = row.primary_score {
        notes.push(format!("primary_score={score}"));
    }
    if let Some(score) = row.secondary_score {
        notes.push(format!("secondary_score={score}"));
    }
    if let Some(probability) = row.double_win_prob {
        notes.push(format!("double_win_prob={probability}"));
    }
    if row.contracts.iter().any(|contract| contract.freeze) {
        notes.push(String::from("contains_freeze_contract"));
    }
    notes
}

fn contract_notes(contract: &AiProfitContract) -> Vec<String> {
    let mut notes = Vec::new();
    if contract.freeze {
        notes.push(String::from("freeze"));
    }
    if contract.price_boost {
        notes.push(String::from("price_boost"));
    }
    if contract.each_way {
        notes.push(String::from("each_way"));
    }
    if let Some(early_payout) = contract.early_payout.as_ref() {
        notes.push(format!("early_payout={early_payout}"));
    }
    notes
}

fn freeze_notes(row: &AiProfitFreezeLeg) -> Vec<String> {
    let mut notes = Vec::new();
    if row.freeze {
        notes.push(String::from("freeze_eligible"));
    }
    if row.frozen {
        notes.push(String::from("currently_frozen"));
    }
    if let Some(retention) = row.unit_retention {
        notes.push(format!("unit_retention={retention}"));
    }
    if !row.result.trim().is_empty() {
        notes.push(format!("result={}", row.result.trim()));
    }
    if row.hedge_details.dutch {
        notes.push(String::from("dutch_hedge"));
    }
    notes
}

fn hedge_notes(hedge_bet: &AiProfitHedgeBet) -> Vec<String> {
    let mut notes = Vec::new();
    if !hedge_bet.market.trim().is_empty() {
        notes.push(format!("hedge_market={}", hedge_bet.market.trim()));
    }
    notes
}

fn hedge_venue(hedge_bet: &AiProfitHedgeBet) -> String {
    let venues = hedge_bet
        .bookies
        .iter()
        .map(|bookie| bookie.display.as_str())
        .filter(|display| !display.trim().is_empty())
        .collect::<Vec<_>>();
    if venues.is_empty() {
        String::from("hedge")
    } else {
        venues.join(", ")
    }
}

fn infer_sport(competition_slug: &str, competitor_count: usize, event_name: &str) -> String {
    let normalized = competition_slug.trim().to_ascii_lowercase();
    if competitor_count > 4 {
        return String::from("horse_racing");
    }
    if normalized.contains("nba")
        || normalized.contains("basketball")
        || normalized.contains("wnba")
    {
        return String::from("basketball");
    }
    if normalized.contains("nfl") || normalized.contains("american-football") {
        return String::from("american_football");
    }
    if normalized.contains("nhl") || normalized.contains("hockey") {
        return String::from("ice_hockey");
    }
    if normalized.contains("mlb") || normalized.contains("baseball") {
        return String::from("baseball");
    }
    if normalized.contains("tennis") {
        return String::from("tennis");
    }
    if normalized.contains("newmarket")
        || normalized.contains("cheltenham")
        || normalized.contains("ascot")
    {
        return String::from("horse_racing");
    }
    if normalized.contains("league")
        || normalized.contains("liga")
        || normalized.contains("uefa")
        || normalized.contains("cup")
        || normalized.contains("championship")
        || event_name.contains(" vs ")
    {
        return String::from("soccer");
    }
    String::from("unknown")
}

fn humanize_slug(value: &str) -> String {
    value
        .split(['_', '-', '/'])
        .filter(|segment| !segment.trim().is_empty())
        .map(|segment| {
            let mut chars = segment.chars();
            match chars.next() {
                Some(first) => {
                    let mut humanized = String::new();
                    humanized.push(first.to_ascii_uppercase());
                    humanized.push_str(&chars.as_str().to_ascii_lowercase());
                    humanized
                }
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn normalize_id_fragment(value: &str) -> String {
    let normalized = value
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .map(|character| character.to_ascii_lowercase())
        .collect::<String>();
    if normalized.is_empty() {
        String::from("unknown")
    } else {
        normalized
    }
}

fn non_empty_or(value: &str, fallback: &str) -> String {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        String::from(fallback)
    } else {
        trimmed.to_string()
    }
}

fn timestamp_to_rfc3339(value: i64) -> Option<String> {
    Utc.timestamp_opt(value, 0)
        .single()
        .map(|timestamp| timestamp.to_rfc3339())
}

fn parse_http_datetime(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc2822(value)
        .ok()
        .map(|timestamp| timestamp.with_timezone(&Utc))
}

#[cfg(test)]
fn fixture_slice() -> Result<AiProfitDashboardSlice> {
    let matcher_filters: AiProfitMatcherFilters = serde_json::from_str(FIXTURE_MATCHER_FILTERS)
        .context("failed to decode AiProfit matcher filter fixture")?;
    let events: Vec<AiProfitEvent> =
        serde_json::from_str(FIXTURE_EVENTS).context("failed to decode AiProfit events fixture")?;
    let aggregates: Vec<AiProfitAggregateRow> = serde_json::from_str(FIXTURE_AGGREGATES)
        .context("failed to decode AiProfit aggregates fixture")?;
    let freeze_legs: Vec<AiProfitFreezeLeg> = serde_json::from_str(FIXTURE_FREEZE_LEGS)
        .context("failed to decode AiProfit freeze fixture")?;
    let refreshed_at = Utc::now().to_rfc3339();
    let aggregate_request = build_aggregate_request_body(&matcher_filters, &events);
    let mut markets = build_aggregate_market_rows(&aggregates);
    markets.extend(build_freeze_market_rows(&freeze_legs, &refreshed_at));

    Ok(AiProfitDashboardSlice {
        health: SourceHealth {
            source: DataSource::aiprofit(),
            mode: SourceLoadMode::Fixture,
            status: SourceHealthStatus::Ready,
            detail: format!(
                "Loaded trimmed AiProfit fixtures: {} aggregate rows, {} freeze rows.",
                aggregates.len(),
                freeze_legs.len()
            ),
            refreshed_at: refreshed_at.clone(),
            latency_ms: None,
            requests_remaining: None,
            requests_limit: None,
            rate_limit_reset_at: None,
        },
        markets,
        endpoint_snapshots: vec![
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("matcher_filters"),
                requested_url: String::from(MATCHER_FILTERS_PATH),
                capture_mode: SourceLoadMode::Fixture,
                payload: serde_json::to_value(&matcher_filters).unwrap_or_default(),
                captured_at: refreshed_at.clone(),
            },
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("events_current"),
                requested_url: String::from(EVENTS_CURRENT_PATH),
                capture_mode: SourceLoadMode::Fixture,
                payload: serde_json::to_value(&events).unwrap_or_default(),
                captured_at: refreshed_at.clone(),
            },
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("aggregates"),
                requested_url: String::from(AGGREGATES_PATH),
                capture_mode: SourceLoadMode::Fixture,
                payload: json!({
                    "request": aggregate_request,
                    "response": serde_json::to_value(&aggregates).unwrap_or_default(),
                }),
                captured_at: refreshed_at.clone(),
            },
            EndpointSnapshot {
                source: DataSource::aiprofit(),
                endpoint_key: String::from("freeze_legs"),
                requested_url: String::from(FREEZE_LEGS_PATH),
                capture_mode: SourceLoadMode::Fixture,
                payload: serde_json::to_value(&freeze_legs).unwrap_or_default(),
                captured_at: refreshed_at,
            },
        ],
    })
}

#[cfg(test)]
mod tests {
    use super::fixture_slice;

    #[test]
    fn fixture_slice_builds_market_rows_and_snapshots() {
        let slice = fixture_slice().expect("fixture slice should parse");

        assert_eq!(slice.markets.len(), 4);
        assert_eq!(slice.endpoint_snapshots.len(), 4);
        assert_eq!(slice.markets[0].source.key(), "aiprofit");
        assert_eq!(slice.markets[0].selection_name, "Aston Villa");
        assert_eq!(slice.markets[0].secondary_venue, "SMARKETS");
        assert!(
            slice.markets[0]
                .notes
                .iter()
                .any(|note| note == "contains_freeze_contract")
        );
    }
}
