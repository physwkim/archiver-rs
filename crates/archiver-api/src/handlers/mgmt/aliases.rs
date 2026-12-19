use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use crate::AppState;
use crate::errors::ApiError;

#[derive(Deserialize)]
pub struct AliasParams {
    /// Real (target) PV name.
    pub pv: String,
    /// Alias name to add or remove.
    pub aliasname: String,
}

/// The request `endpoint` for `params`, sent to the appliance that
/// archives the alias's PV, as Java's Add/RemoveAliasAction route it.
async fn to_owner(
    state: &AppState,
    headers: &HeaderMap,
    endpoint: &str,
    params: &AliasParams,
) -> Option<Response> {
    let qs = format!(
        "pv={}&aliasname={}",
        urlencoding::encode(&params.pv),
        urlencoding::encode(&params.aliasname),
    );
    super::try_mgmt_dispatch(state, &params.pv, endpoint, &qs, headers).await
}

/// `GET /mgmt/bpl/addAlias?pv=<target>&aliasname=<alias>`
/// Java-compatible: `pv` is the real PV, `aliasname` is the alias.
pub async fn add_alias(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<AliasParams>,
) -> Result<Response, ApiError> {
    if params.pv.is_empty() || params.aliasname.is_empty() {
        return Err(ApiError::BadRequest(
            "pv and aliasname are required".to_string(),
        ));
    }
    if let Some(resp) = to_owner(&state, &headers, "addAlias", &params).await {
        return Ok(resp);
    }
    // Java refuses an alias name any appliance has a PV of.
    if state
        .pv_query
        .get_pv(&params.aliasname)
        .ok()
        .flatten()
        .is_none()
    {
        let names = super::pv_control::claims(&state, &params.aliasname, Some(&params.pv), &[])?;
        super::pv_control::refuse_any_claimed_elsewhere(&state, names).await?;
    }
    // Not while the PV is reassigned or deleted, which would leave the
    // alias here and the PV nowhere or on the peer.
    let _held = state
        .archiver_cmd
        .hold_pvs(&[&params.pv])
        .await
        .map_err(ApiError::internal)?;
    state
        .pv_cmd
        .add_alias(&params.aliasname, &params.pv)
        .map_err(|e| ApiError::BadRequest(format!("{e}")))?;
    let resp = serde_json::json!({
        "status": "ok",
        "pv": params.pv,
        "aliasname": params.aliasname,
    });
    Ok(axum::Json(resp).into_response())
}

/// `GET /mgmt/bpl/removeAlias?pv=<target>&aliasname=<alias>`
///
/// Verifies that `aliasname` actually points at `pv` before deleting, so a
/// caller passing the wrong target gets a 400 instead of silently removing
/// an unrelated alias and getting back a misleading "ok" response.
pub async fn remove_alias(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<AliasParams>,
) -> Result<Response, ApiError> {
    if params.pv.is_empty() || params.aliasname.is_empty() {
        return Err(ApiError::BadRequest(
            "pv and aliasname are required".to_string(),
        ));
    }
    // An alias is removed where its row is: here, or with its PV. A
    // request the cluster leaves here looks again, for a reassign may
    // have brought the row meanwhile.
    let removed = match remove_here(&state, &params).await? {
        Some(removed) => removed,
        None => match to_owner(&state, &headers, "removeAlias", &params).await {
            Some(resp) => return Ok(resp),
            None => remove_here(&state, &params).await?.unwrap_or(false),
        },
    };
    let resp = serde_json::json!({
        "status": if removed { "ok" } else { "not_found" },
        "pv": params.pv,
        "aliasname": params.aliasname,
    });
    Ok(axum::Json(resp).into_response())
}

/// Remove `params`' alias if its row is here, `None` if not, deciding
/// while holding its PV, which a reassign takes the row along with.
async fn remove_here(state: &AppState, params: &AliasParams) -> Result<Option<bool>, ApiError> {
    let _held = state
        .archiver_cmd
        .hold_pvs(&[&params.pv])
        .await
        .map_err(ApiError::internal)?;
    let Some(row) = state
        .pv_query
        .get_pv(&params.aliasname)
        .map_err(ApiError::internal)?
    else {
        return Ok(None);
    };
    // A row that is not an alias of `pv` is refused, not removed: the
    // caller named something else.
    match row.alias_for.as_deref() {
        None => Err(ApiError::BadRequest(format!(
            "'{}' is a real PV, not an alias",
            params.aliasname
        ))),
        Some(target) if target != params.pv => Err(ApiError::BadRequest(format!(
            "alias '{}' targets '{}', not '{}'",
            params.aliasname, target, params.pv
        ))),
        Some(_) => state
            .pv_cmd
            .remove_alias(&params.aliasname)
            .map(Some)
            .map_err(ApiError::internal),
    }
}

/// `GET /mgmt/bpl/getAllAliases`
/// Returns: `[{"aliasName": ..., "srcPVName": ...}, ...]`
pub async fn get_all_aliases(State(state): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let pairs = state.pv_query.all_aliases().map_err(ApiError::internal)?;
    let json: Vec<serde_json::Value> = pairs
        .into_iter()
        .map(|(alias, src)| {
            serde_json::json!({
                "aliasName": alias,
                "srcPVName": src,
            })
        })
        .collect();
    Ok(axum::Json(json))
}

/// `GET /mgmt/bpl/getAllExpandedPVNames`
/// All names known to the registry (real PVs + aliases).
pub async fn get_all_expanded_pv_names(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ApiError> {
    let names = state
        .pv_query
        .expanded_pv_names()
        .map_err(ApiError::internal)?;
    Ok(axum::Json(names))
}
