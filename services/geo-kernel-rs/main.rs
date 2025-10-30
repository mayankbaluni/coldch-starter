use actix_web::{post, web, App, HttpResponse, HttpServer};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct PointReq {
    lat: f64,
    lon: f64,
    // simple square for demo: min/max
    min_lat: f64,
    min_lon: f64,
    max_lat: f64,
    max_lon: f64,
}

#[derive(Serialize)]
struct GeoResp {
    inside: bool,
}

#[post("/geo/inside")]
async fn inside(req: web::Json<PointReq>) -> actix_web::Result<HttpResponse> {
    let ok = req.lat >= req.min_lat && req.lat <= req.max_lat &&
             req.lon >= req.min_lon && req.lon <= req.max_lon;
    Ok(HttpResponse::Ok().json(GeoResp{ inside: ok }))
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    println!("geo-kernel-rs listening on :8091");
    HttpServer::new(|| App::new().service(inside))
        .bind(("0.0.0.0", 8091))?
        .run()
        .await
}
