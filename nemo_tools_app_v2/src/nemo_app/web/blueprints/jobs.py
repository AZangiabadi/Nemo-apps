from __future__ import annotations

from pathlib import Path

from flask import Blueprint, abort, jsonify, redirect, render_template, request, send_file, url_for

from ..common import config, history_owner, job_store

jobs_blueprint = Blueprint("jobs", __name__)


@jobs_blueprint.after_request
def no_cache(response):
    response.headers["Cache-Control"] = "private, no-store"
    return response


@jobs_blueprint.get("/jobs/<job_id>")
def detail(job_id: str):
    job = job_store().get(job_id)
    if not job:
        abort(404)
    if job.kind == "newsletter_compare" and job.status == "completed":
        return redirect(url_for("newsletter.review", job_id=job.id))
    template = (
        "missed_reservations_result.html" if job.kind == "missed_reservations" else "job.html"
    )
    return render_template(template, job=job, logs=job_store().logs(job_id) if job.finished else [])


@jobs_blueprint.get("/jobs/<job_id>/status")
def status(job_id: str):
    job = job_store().get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    files = [
        {
            "label": Path(relative).name,
            "url": url_for("jobs.download", job_id=job_id, file_index=index),
        }
        for index, relative in enumerate(job.result.get("files", []))
    ]
    return jsonify(
        {
            "id": job.id,
            "title": job.title,
            "summary": job.summary,
            "status": job.status,
            "current": job.current,
            "total": job.total,
            "finished": job.finished,
            "error": job.error,
            "logs": job_store().logs(job.id),
            "files": files,
            "data": job.result.get("data", {}) if job.status == "completed" else {},
            "created_at": job.created_at,
            "started_at": job.started_at,
            "finished_at": job.finished_at,
        }
    )


@jobs_blueprint.get("/jobs/<job_id>/files/<int:file_index>")
def download(job_id: str, file_index: int):
    job = job_store().get(job_id)
    if not job or job.status != "completed":
        abort(404)
    files = list(job.result.get("files", []))
    if file_index < 0 or file_index >= len(files):
        abort(404)
    job_dir = (config().jobs_dir / job_id).resolve()
    path = (job_dir / files[file_index]).resolve()
    if not path.is_relative_to(job_dir) or not path.is_file():
        abort(404)
    return send_file(path, as_attachment=True, download_name=path.name)


@jobs_blueprint.get("/jobs")
def history():
    page = max(1, min(request.args.get("page", 1, type=int), 100000))
    rows = job_store().recent(history_owner(), (page - 1) * 25)
    settings = config()
    return render_template(
        "history.html",
        rows=rows[:25],
        more=len(rows) > 25,
        page=page,
        retention=settings.output_retention_days,
        health=job_store().health(),
        integrations={
            "NEMO billing": bool(settings.read_only_api_token),
            "Gold logs": bool(settings.angstrom_log_app_url),
            "Jumbotron": bool(settings.jumbotron_api_token),
            "Mailchimp": bool(settings.mailchimp_api_key),
        },
    )


@jobs_blueprint.post("/jobs/<job_id>/generate")
def approve(job_id: str):
    if not job_store().approve_preview(job_id, history_owner()):
        abort(409, "Preview expired, already submitted or belongs to another session.")
    return redirect(url_for("jobs.detail", job_id=job_id))
