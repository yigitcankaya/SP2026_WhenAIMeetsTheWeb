# When AI Meets the Web

This repository contains the research artifacts for **"When AI Meets the Web:
Prompt Injection Risks in Third-Party AI Chatbot Plugins"**, accepted at IEEE
Security & Privacy 2026.

Code organization:

- [`CommonCrawlScan/`](CommonCrawlScan/) scans Common Crawl WARC archives for
  public websites that use third-party AI chatbot plugins.
- [`UGCBuster/`](UGCBuster/) implements the UGCBuster defense, which identifies
  webpage regions likely to contain user-generated or third-party content before
  that content is used in RAG or chatbot knowledge-base construction.

Each subdirectory has its own README with setup instructions, required
dependencies, configuration, and expected outputs.

## Paper

- Paper: [https://arxiv.org/abs/2511.05797](https://arxiv.org/abs/2511.05797)

## Contact

For questions about the paper or artifacts, please contact Yigitcan Kaya:
[https://yigitcankaya.github.io/](https://yigitcankaya.github.io/)

## Citation

If you use this code or build on the paper, please cite:

```bibtex
@inproceedings{kaya2026when,
  title     = {When AI Meets the Web: Prompt Injection Risks in Third-Party AI Chatbot Plugins},
  author    = {Kaya, Yigitcan and Landerer, Anton and Pletinckx, Stijn and Zimmermann, Michelle and Kruegel, Christopher and Vigna, Giovanni},
  booktitle = {2026 IEEE Symposium on Security and Privacy (SP)},
  year      = {2026},
  note      = {arXiv:2511.05797},
  url       = {https://arxiv.org/abs/2511.05797},
  doi       = {10.48550/arXiv.2511.05797}
}
```