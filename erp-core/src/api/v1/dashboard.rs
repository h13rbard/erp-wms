use crate::application::dashboard_svc::{
    obtener_dashboard_ejecutivo, DashboardEjecutivoResponse, DashboardKpisQuery, ErrorDashboardSvc,
};
use crate::error::AppError;
use crate::AppState;
use axum::extract::{Query, State};
use axum::routing::get;
use axum::{Json, Router};

pub fn router() -> Router<AppState> {
    Router::new().route("/dashboard/kpis", get(get_dashboard_kpis_handler))
}

async fn get_dashboard_kpis_handler(
    State(state): State<AppState>,
    Query(query): Query<DashboardKpisQuery>,
) -> Result<Json<DashboardEjecutivoResponse>, AppError> {
    let resp = obtener_dashboard_ejecutivo(&state.pool, query)
        .await
        .map_err(mapear_error_dashboard)?;
    Ok(Json(resp))
}

fn mapear_error_dashboard(err: ErrorDashboardSvc) -> AppError {
    match err {
        ErrorDashboardSvc::RangoFechasInvalido(..) => AppError::BadRequest(err.to_string()),
        ErrorDashboardSvc::Db(db_err) => AppError::Database(db_err),
    }
}
