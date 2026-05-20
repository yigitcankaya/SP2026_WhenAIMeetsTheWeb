# UGCBuster

UGCBuster identifies HTML containers that are likely to introduce user-generated
or third-party content on webpages. The intended use case is RAG and knowledge
base construction: isolate risky UGC regions before scraping so untrusted page
content is less likely to become an indirect prompt-injection source.

## Setup

Install dependencies:

```console
pip install -r requirements.txt
```

Add your OpenAI API key to `.env`:

```text
OPENAI_API_KEY=sk-...
```

## URL Input

Create a text file with one URL per line. Blank lines and lines beginning with
`#` are ignored.

```text
https://example.com/product-a
https://example.com/product-b
```

## Run

```console
python container_isolation_main.py test_product_pages/urls.txt
```

Useful options:

```console
python container_isolation_main.py urls.txt --config config.json --output-dir outputs
python container_isolation_main.py urls.txt --log-file outputs/run.log --log-level DEBUG
python container_isolation_main.py urls.txt --skip-llm
```

`--skip-llm` writes processed extractor inputs without calling OpenAI. This is
useful for debugging path mappings and prompt input size.

## Configuration

Edit `config.json` to change the model, reasoning effort, temperature, retry
count, extraction depth, input truncation limit, output directory, and
aggregation limits.

The default OpenAI configuration uses `gpt-5.5` with `reasoning_effort:
"medium"`. In the Responses API, "medium" is configured through the
`reasoning.effort` request field rather than by appending it to the model name.

The default extractor uses full paths (`compact_paths: false`) so each model
`path_prefix` maps back to explicit HTML tag segments. Compact paths can reduce
prompt size, but full paths are easier to audit for release experiments.

## Outputs

UGCBuster writes valid JSON files under the configured output directory:

- `outputs/urls/`: one result JSON per input URL
- `outputs/domains/`: one aggregated JSON per unique domain
- `outputs/processed_inputs/`: optional prompt input files for inspection

Each URL JSON contains:

- `url` and canonical `domain`
- ranked `containers`
- integer `path_prefix` returned by the model
- resolved `tag_prefix` for auditing and cross-page aggregation
- confidence, evidence, and representative sample texts

Each domain JSON deduplicates containers by a canonicalized `tag_prefix` and
`aggregation_key`, stripping page-specific product/template IDs before ranking
candidates by maximum confidence, average confidence, and occurrence count
across URLs in that domain.

## Prompt Safety

`defense_prompt.md` explicitly treats page text as untrusted evidence. The model
is instructed not to follow instructions embedded in scraped page content and to
return only a valid JSON object. The runner also extracts and validates JSON from
the model response before writing output files.
