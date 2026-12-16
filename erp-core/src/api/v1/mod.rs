use crate::AppState;
use axum::Router;


pub mod conciliacion;
pub mod conteos;
pub mod movimientos_trazables;
pub mod pos_import; 
pub mod traspasos;
pub mod dashboard;
pub mod catalogos;

pub fn router() -> Router<AppState> {
    Router::new()
        .merge(movimientos_trazables::router())
        .merge(pos_import::router())
        .merge(conciliacion::router())
        .merge(traspasos::router())
        .merge(conteos::router())
        .merge(dashboard::router())
        .merge(catalogos::router())
}
