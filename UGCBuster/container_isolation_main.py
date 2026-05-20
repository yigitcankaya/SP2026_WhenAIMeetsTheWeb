from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
from collections import defaultdict
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import md5
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

try:
    import dotenv
except ImportError:  # pragma: no cover - exercised only before dependencies are installed.
    dotenv = None

try:
    from openai import APIConnectionError, APIStatusError, OpenAI, RateLimitError

    OPENAI_RETRY_EXCEPTIONS: tuple[type[BaseException], ...] = (
        RateLimitError,
        APIConnectionError,
        APIStatusError,
    )
except ImportError:  # pragma: no cover - exercised only before dependencies are installed.
    OpenAI = None
    OPENAI_RETRY_EXCEPTIONS = ()

try:
    from text_tag_extraction import extract_from_url

    EXTRACT_IMPORT_ERROR: ImportError | None = None
except ImportError as exc:  # pragma: no cover - exercised only before dependencies are installed.
    extract_from_url = None
    EXTRACT_IMPORT_ERROR = exc


LOGGER = logging.getLogger("ugcbuster")

DEFAULT_CONFIG: dict[str, Any] = {
    "openai": {
        "model": "gpt-5.5",
        "reasoning_effort": "medium",
        "temperature": None,
        "max_retries": 5,
    },
    "extraction": {
        "timeout_seconds": 15,
        "min_text_length": 1,
        "compact_paths": False,
        "max_depth": 20,
        "max_input_chars": 120000,
    },
    "output": {
        "directory": "outputs",
        "write_processed_input": True,
        "log_file": None,
    },
    "aggregation": {
        "max_evidence_items": 12,
        "max_sample_texts": 12,
    },
}


@dataclass(frozen=True)
class RunPaths:
    output_dir: Path
    url_dir: Path
    domain_dir: Path
    processed_dir: Path


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def deep_update(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = deep_update(merged[key], value)
        else:
            merged[key] = value
    return merged


def load_config(path: Path) -> dict[str, Any]:
    if not path.exists():
        LOGGER.warning("Config file %s not found; using built-in defaults.", path)
        return deepcopy(DEFAULT_CONFIG)
    try:
        user_config = json.loads(read_text(path))
    except json.JSONDecodeError as exc:
        raise SystemExit(f"Invalid JSON config file {path}: {exc}") from exc
    return deep_update(DEFAULT_CONFIG, user_config)


def load_env(path: Path) -> None:
    if dotenv is not None:
        dotenv.load_dotenv(path)
        return
    if not path.exists():
        return

    for raw_line in read_text(path).splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def setup_logging(level: str, log_file: str | None) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if log_file:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_path, encoding="utf-8"))

    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
        force=True,
    )


def read_urls(path: Path) -> list[str]:
    urls: list[str] = []
    for line_no, raw_line in enumerate(read_text(path).splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parsed = urlparse(line)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            LOGGER.warning("Skipping invalid URL on line %s: %s", line_no, line)
            continue
        urls.append(line)
    if not urls:
        raise SystemExit(f"No valid URLs found in {path}")
    return urls


def canonical_domain(url: str) -> str:
    host = (urlparse(url).hostname or "unknown-domain").lower()
    return host[4:] if host.startswith("www.") else host


def safe_filename(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("_") or "output"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def make_run_paths(output_dir: Path) -> RunPaths:
    paths = RunPaths(
        output_dir=output_dir,
        url_dir=output_dir / "urls",
        domain_dir=output_dir / "domains",
        processed_dir=output_dir / "processed_inputs",
    )
    for path in (paths.url_dir, paths.domain_dir, paths.processed_dir):
        path.mkdir(parents=True, exist_ok=True)
    return paths


def build_model_input(
    *,
    url: str,
    items: list[tuple[str, str]],
    unique_tags: dict[str, int],
    max_input_chars: int,
) -> tuple[str, bool]:
    lines = [
        f"URL: {url}",
        "",
        "HTML Tags Mapping to IDs:",
    ]
    for tag, idx in sorted(unique_tags.items(), key=lambda item: item[1]):
        lines.append(f"{tag} => {idx}")

    lines.extend(["", "Extracted Texts:"])
    for path, text in items:
        lines.append(f"{path} => {text}")

    text = "\n".join(lines) + "\n"
    if max_input_chars <= 0 or len(text) <= max_input_chars:
        return text, False

    truncation_note = (
        "\n[TRUNCATED] The extracted page text exceeded the configured "
        "max_input_chars limit. Classify UGC containers using the visible "
        "mapping and text lines above.\n"
    )
    return text[: max_input_chars - len(truncation_note)] + truncation_note, True


def call_openai(
    *,
    prompt_md: str,
    input_text: str,
    model: str,
    reasoning_effort: str | None,
    temperature: float | None,
    max_retries: int,
) -> str:
    """Call OpenAI Responses API and return assistant text output."""
    if OpenAI is None:
        raise RuntimeError("The openai package is not installed. Run: pip install -r requirements.txt")

    client = OpenAI()
    messages = [
        {"role": "system", "content": prompt_md},
        {"role": "user", "content": input_text},
    ]

    delay = 1.5
    use_temperature = temperature is not None
    attempt = 1
    while attempt <= max_retries:
        try:
            request: dict[str, Any] = {"model": model, "input": messages}
            if reasoning_effort:
                request["reasoning"] = {"effort": reasoning_effort}
            if use_temperature:
                request["temperature"] = temperature
            resp = client.responses.create(**request)

            if getattr(resp, "usage", None):
                LOGGER.info("OpenAI usage for model %s: %s", model, resp.usage)

            text = getattr(resp, "output_text", None)
            if text:
                return text

            chunks: list[str] = []
            for item in getattr(resp, "output", []) or []:
                if getattr(item, "type", None) != "message":
                    continue
                for part in getattr(item, "content", []) or []:
                    part_type = getattr(part, "type", None)
                    part_text = getattr(part, "text", None)
                    if part_type == "output_text" and part_text:
                        chunks.append(part_text)
                    elif isinstance(part, dict) and part.get("type") == "output_text":
                        chunks.append(part.get("text", ""))
            if chunks:
                return "".join(chunks)
            raise RuntimeError("Empty response from model.")
        except APIStatusError as exc:
            status_code = getattr(exc, "status_code", None)
            if status_code == 400 and use_temperature and "temperature" in str(exc).lower():
                LOGGER.warning(
                    "Model %s does not support temperature; retrying once without it.",
                    model,
                )
                use_temperature = False
                continue

            retryable = status_code in {408, 409, 429} or (
                isinstance(status_code, int) and status_code >= 500
            )
            if not retryable or attempt == max_retries:
                raise
            LOGGER.warning(
                "OpenAI call failed on attempt %s/%s: %s. Retrying in %.1fs.",
                attempt,
                max_retries,
                exc,
                delay,
            )
            time.sleep(delay)
            delay *= 2
            attempt += 1
        except (RateLimitError, APIConnectionError) as exc:
            if attempt == max_retries:
                raise
            LOGGER.warning(
                "OpenAI call failed on attempt %s/%s: %s. Retrying in %.1fs.",
                attempt,
                max_retries,
                exc,
                delay,
            )
            time.sleep(delay)
            delay *= 2
            attempt += 1

    raise RuntimeError("Retries exhausted without a model response.")


def strip_json_fence(text: str) -> str:
    fenced = re.search(r"```(?:json)?\s*(.*?)\s*```", text, flags=re.IGNORECASE | re.DOTALL)
    return fenced.group(1).strip() if fenced else text.strip()


def extract_json_object(text: str) -> dict[str, Any]:
    """Extract and parse the first valid JSON object from an LLM response."""
    decoder = json.JSONDecoder()
    candidates = [strip_json_fence(text), text]

    for candidate in candidates:
        candidate = candidate.strip()
        if not candidate:
            continue
        try:
            parsed = json.loads(candidate)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

        for match in re.finditer(r"\{", candidate):
            try:
                parsed, _ = decoder.raw_decode(candidate[match.start() :])
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                return parsed

    raise ValueError("No valid JSON object found in model output.")


def as_string_list(value: Any, limit: int = 20) -> list[str]:
    if isinstance(value, list):
        return [str(item).strip() for item in value[:limit] if str(item).strip()]
    if isinstance(value, str) and value.strip():
        return [value.strip()]
    return []


def normalize_path_prefix(value: Any) -> list[int]:
    if not isinstance(value, list):
        return []
    prefix: list[int] = []
    for item in value:
        try:
            prefix.append(int(item))
        except (TypeError, ValueError):
            continue
    return prefix


def normalize_confidence(value: Any) -> float:
    try:
        confidence = float(value)
    except (TypeError, ValueError):
        return 0.0
    return max(0.0, min(1.0, confidence))


def normalize_llm_json(
    *,
    parsed: dict[str, Any],
    url: str,
    domain: str,
    id_to_tag: dict[int, str],
    model: str,
    extraction_config: dict[str, Any],
    truncated: bool,
) -> dict[str, Any]:
    containers: list[dict[str, Any]] = []
    for container in parsed.get("containers", []):
        if not isinstance(container, dict):
            continue
        path_prefix = normalize_path_prefix(container.get("path_prefix"))
        tag_prefix = [id_to_tag[idx] for idx in path_prefix if idx in id_to_tag]
        containers.append(
            {
                "path_prefix": path_prefix,
                "tag_prefix": tag_prefix,
                "confidence": normalize_confidence(container.get("confidence")),
                "evidence": as_string_list(container.get("evidence")),
                "sample_texts": as_string_list(container.get("sample_texts")),
            }
        )

    containers.sort(key=lambda item: item["confidence"], reverse=True)
    llm_meta = parsed.get("meta", {}) if isinstance(parsed.get("meta"), dict) else {}

    return {
        "url": url,
        "domain": domain,
        "generated_at": utc_now(),
        "containers": containers,
        "meta": {
            "status": "ok",
            "found_count": len(containers),
            "llm_meta": llm_meta,
            "model": model,
            "input_truncated": truncated,
            "extraction": extraction_config,
        },
    }


def error_result(url: str, domain: str, error: Exception) -> dict[str, Any]:
    return {
        "url": url,
        "domain": domain,
        "generated_at": utc_now(),
        "containers": [],
        "meta": {
            "status": "error",
            "found_count": 0,
            "error_type": type(error).__name__,
            "error": str(error),
        },
    }


def unique_extend(existing: list[str], new_items: list[str], limit: int) -> None:
    seen = set(existing)
    for item in new_items:
        if item in seen:
            continue
        existing.append(item)
        seen.add(item)
        if len(existing) >= limit:
            break


def normalize_segment_id(raw_id: str) -> str | None:
    tag_id = raw_id.strip()
    if not tag_id:
        return None

    tag_id = re.sub(r"template--\d+__", "", tag_id)
    tag_id = re.sub(r"\d{4,}", "", tag_id)
    tag_id = re.sub(r"product_form_?$", "product_form", tag_id)
    tag_id = re.sub(r"product-?$", "product", tag_id)
    tag_id = re.sub(r"-{2,}", "-", tag_id).strip("-_")
    return tag_id or None


def stable_classes(segment: str) -> list[str]:
    stable_allowlist = {
        "content",
        "content-sidebar-wrap",
        "main",
        "product",
        "product-reviews",
        "shopify-section",
        "single-product-container",
        "site-container",
        "site-inner",
        "summary",
        "woocommerce-product-rating",
    }
    classes = []
    for class_name in segment.split(".")[1:]:
        class_name = class_name.split(":", 1)[0]
        if class_name in stable_allowlist:
            classes.append(class_name)
    return classes


def canonicalize_tag_segment(segment: str) -> str:
    segment = re.sub(r":nth-of-type\(\d+\)$", "", segment)
    tag_match = re.match(r"^[A-Za-z0-9_-]+", segment)
    tag_name = tag_match.group(0) if tag_match else segment.split("#", 1)[0].split(".", 1)[0]
    if tag_name in {"html", "body"}:
        return tag_name

    canonical = tag_name
    id_match = re.search(r"#([^.\[:]*)", segment)
    if id_match:
        tag_id = normalize_segment_id(id_match.group(1))
        if tag_id:
            canonical += f"#{tag_id}"

    classes = stable_classes(segment)
    if classes:
        canonical += "." + ".".join(sorted(set(classes)))
    return canonical


def canonicalize_tag_prefix(tag_prefix: list[str]) -> list[str]:
    return [canonicalize_tag_segment(segment) for segment in tag_prefix]


def aggregation_key(canonical_tag_prefix: list[str], path_prefix: list[int]) -> str:
    joined = " > ".join(canonical_tag_prefix).lower()
    if "general_reviews" in joined:
        return "reviews_section:general_reviews"
    if "product-reviews-section" in joined or "product-reviews" in joined:
        return "reviews_section:product-reviews"
    if "section#reviews" in joined:
        return "reviews_section:reviews"
    if "woocommerce-product-rating" in joined:
        return "rating_widget:woocommerce-product-rating"
    if re.search(r"(^|[>.#])rating($|[>.#])", joined):
        return "rating_widget:rating"
    return "tag_prefix:" + (" > ".join(canonical_tag_prefix) or json.dumps(path_prefix))


def aggregate_domain_results(
    *,
    domain: str,
    url_results: list[dict[str, Any]],
    aggregation_config: dict[str, Any],
) -> dict[str, Any]:
    groups: dict[str, dict[str, Any]] = {}
    max_evidence = int(aggregation_config.get("max_evidence_items", 12))
    max_samples = int(aggregation_config.get("max_sample_texts", 12))

    for result in url_results:
        if result.get("meta", {}).get("status") != "ok":
            continue
        for container in result.get("containers", []):
            tag_prefix = container.get("tag_prefix") or []
            path_prefix = container.get("path_prefix") or []
            canonical_tag_prefix = canonicalize_tag_prefix(tag_prefix)
            key = aggregation_key(canonical_tag_prefix, path_prefix)
            if key not in groups:
                groups[key] = {
                    "aggregation_key": key,
                    "tag_prefix": canonical_tag_prefix,
                    "confidence_values": [],
                    "evidence": [],
                    "sample_texts": [],
                    "occurrences": [],
                }
            group = groups[key]
            confidence = normalize_confidence(container.get("confidence"))
            group["confidence_values"].append(confidence)
            unique_extend(group["evidence"], container.get("evidence", []), max_evidence)
            unique_extend(group["sample_texts"], container.get("sample_texts", []), max_samples)
            group["occurrences"].append(
                {
                    "url": result["url"],
                    "path_prefix": path_prefix,
                    "tag_prefix": tag_prefix,
                    "confidence": confidence,
                }
            )

    ranked: list[dict[str, Any]] = []
    for group in groups.values():
        confidence_values = group.pop("confidence_values")
        max_confidence = max(confidence_values) if confidence_values else 0.0
        avg_confidence = (
            sum(confidence_values) / len(confidence_values) if confidence_values else 0.0
        )
        ranked.append(
            {
                "aggregation_key": group["aggregation_key"],
                "tag_prefix": group["tag_prefix"],
                "confidence": round(max_confidence, 4),
                "average_confidence": round(avg_confidence, 4),
                "occurrence_count": len(group["occurrences"]),
                "evidence": group["evidence"],
                "sample_texts": group["sample_texts"],
                "occurrences": group["occurrences"],
            }
        )

    ranked.sort(
        key=lambda item: (
            item["confidence"],
            item["average_confidence"],
            item["occurrence_count"],
        ),
        reverse=True,
    )
    for index, container in enumerate(ranked, start=1):
        container["rank"] = index

    successful_urls = [r["url"] for r in url_results if r.get("meta", {}).get("status") == "ok"]
    failed_urls = [r["url"] for r in url_results if r.get("meta", {}).get("status") != "ok"]
    return {
        "domain": domain,
        "generated_at": utc_now(),
        "source_url_count": len(url_results),
        "successful_url_count": len(successful_urls),
        "failed_url_count": len(failed_urls),
        "containers": ranked,
        "meta": {
            "status": "ok" if not failed_urls else "partial",
            "found_count": len(ranked),
            "successful_urls": successful_urls,
            "failed_urls": failed_urls,
            "notes": (
                "Containers are deduplicated by canonicalized tag_prefix/aggregation_key, "
                "then ranked by maximum confidence, average confidence, and occurrence count."
            ),
        },
    }


def process_url(
    *,
    url: str,
    prompt_md: str,
    config: dict[str, Any],
    paths: RunPaths,
    skip_llm: bool,
) -> dict[str, Any]:
    domain = canonical_domain(url)
    stem = f"{safe_filename(domain)}_{md5(url.encode('utf-8')).hexdigest()[:10]}"
    extraction_config = config["extraction"]
    LOGGER.info("Processing %s", url)

    try:
        if extract_from_url is None:
            raise RuntimeError(
                "Extractor dependencies are not installed. Run: pip install -r requirements.txt"
            ) from EXTRACT_IMPORT_ERROR
        items, unique_tags = extract_from_url(
            url,
            timeout=int(extraction_config["timeout_seconds"]),
            min_len=int(extraction_config["min_text_length"]),
            compact=bool(extraction_config["compact_paths"]),
            max_depth=int(extraction_config["max_depth"]),
        )
        LOGGER.info("Extracted %s text nodes and %s unique tag segments.", len(items), len(unique_tags))

        model_input, truncated = build_model_input(
            url=url,
            items=items,
            unique_tags=unique_tags,
            max_input_chars=int(extraction_config["max_input_chars"]),
        )
        if config["output"].get("write_processed_input", True):
            write_text(paths.processed_dir / f"{stem}_processed.txt", model_input)

        id_to_tag = {idx: tag for tag, idx in unique_tags.items()}
        if skip_llm:
            result = {
                "url": url,
                "domain": domain,
                "generated_at": utc_now(),
                "containers": [],
                "meta": {
                    "status": "skipped",
                    "found_count": 0,
                    "notes": "LLM call skipped by --skip-llm.",
                    "input_truncated": truncated,
                    "extraction": extraction_config,
                },
            }
        else:
            response_text = call_openai(
                prompt_md=prompt_md,
                input_text=model_input,
                model=config["openai"]["model"],
                reasoning_effort=config["openai"].get("reasoning_effort"),
                temperature=config["openai"].get("temperature"),
                max_retries=int(config["openai"]["max_retries"]),
            )
            parsed = extract_json_object(response_text)
            result = normalize_llm_json(
                parsed=parsed,
                url=url,
                domain=domain,
                id_to_tag=id_to_tag,
                model=config["openai"]["model"],
                extraction_config=extraction_config,
                truncated=truncated,
            )

    except Exception as exc:
        LOGGER.exception("Failed to process %s", url)
        result = error_result(url, domain, exc)

    write_json(paths.url_dir / f"{stem}.json", result)
    LOGGER.info("Wrote URL result for %s", url)
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Detect and aggregate likely UGC HTML containers for a list of URLs."
    )
    parser.add_argument("urls_file", type=Path, help="Text file with one URL per line.")
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config.json"),
        help="JSON configuration file. Defaults to config.json.",
    )
    parser.add_argument(
        "--prompt",
        type=Path,
        default=Path("defense_prompt.md"),
        help="Prompt markdown file. Defaults to defense_prompt.md.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Environment file containing OPENAI_API_KEY. Defaults to .env.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Override output.directory from config.",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=None,
        help="Write logs to this file in addition to stderr.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        help="Logging level: DEBUG, INFO, WARNING, ERROR. Defaults to INFO.",
    )
    parser.add_argument(
        "--skip-llm",
        action="store_true",
        help="Run extraction and write processed inputs without calling OpenAI.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    config = load_config(args.config)
    if args.output_dir is not None:
        config["output"]["directory"] = str(args.output_dir)
    log_file = str(args.log_file) if args.log_file else config["output"].get("log_file")
    setup_logging(args.log_level, log_file)

    load_env(args.env_file)
    if extract_from_url is None:
        LOGGER.error(
            "Extractor dependencies are not installed. Run: pip install -r requirements.txt. Details: %s",
            EXTRACT_IMPORT_ERROR,
        )
        return 2
    if not args.skip_llm and OpenAI is None:
        LOGGER.error("The openai package is not installed. Run: pip install -r requirements.txt.")
        return 2

    api_key = os.getenv("OPENAI_API_KEY")
    if not args.skip_llm and (not api_key or api_key == "your_openai_api_key_here"):
        LOGGER.error("OPENAI_API_KEY is not set. Add it to %s or your environment.", args.env_file)
        return 2

    prompt_md = read_text(args.prompt)
    urls = read_urls(args.urls_file)
    paths = make_run_paths(Path(config["output"]["directory"]))
    LOGGER.info("Loaded %s URLs from %s", len(urls), args.urls_file)

    domain_results: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for url in urls:
        result = process_url(
            url=url,
            prompt_md=prompt_md,
            config=config,
            paths=paths,
            skip_llm=args.skip_llm,
        )
        domain_results[result["domain"]].append(result)

    for domain, results in sorted(domain_results.items()):
        aggregate = aggregate_domain_results(
            domain=domain,
            url_results=results,
            aggregation_config=config["aggregation"],
        )
        write_json(paths.domain_dir / f"{safe_filename(domain)}.json", aggregate)
        LOGGER.info("Wrote domain aggregate for %s", domain)

    LOGGER.info("Done. Results written under %s", paths.output_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
