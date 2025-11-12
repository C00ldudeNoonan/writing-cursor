# Dagster Blog Content Workspace

This workspace is set up for drafting technical blog posts for the Dagster blog (https://dagster.io/blog).

## Structure

```
writing cursor/
├── abstracts/          # New blog posts start here - outlines, abstracts, initial drafts
├── drafts/             # Work-in-progress full blog posts (expanded from abstracts)
├── code_snippets/      # Runnable code examples organized by blog post slug
└── .cursorrules        # Cursor AI rules for writing assistance
```

## Getting Started

1. **Create new blog in abstracts**: New blog posts start in the `abstracts/` folder
2. **Follow naming conventions**: Use `slug-title.md` format for abstracts (e.g., `python-performance-optimization.md`)
3. **Expand to drafts**: When ready to write the full post, move to `drafts/` with `YYYY-MM-DD-slug-title.md` format
4. **Organize code snippets**: Create `code_snippets/[blog-slug]/` folder for examples
5. **Reference the rules**: The `.cursorrules` file contains all writing guidelines

## Writing Guidelines

### Quick Reference

**Tone**: Conversational, practical, technically credible but approachable
**Voice**: Second-person for how-to, first-person plural for community insights
**Structure**: Hook → Problem → Framework → Examples → Implementation → Closing
**Code**: Software-Defined Assets, explicit imports, production-ready patterns

### Key Principles

- ✅ Lead with story, not product
- ✅ Empower the practitioner
- ✅ Show real examples with actual numbers
- ✅ Use clear, actionable frameworks
- ❌ No marketing fluff or corporate speak
- ❌ No "What is Dagster" explainers
- ❌ No heavy product pitches

## File Naming

- **Blog posts**: `YYYY-MM-DD-slug-title.md`
- **Code snippets**: `code_snippets/[blog-slug]/descriptive_name.py`
- **Images**: `[blog-slug]-[description].png`

## Code Examples

- **Inline snippets** (< 20 lines): Keep in markdown
- **Complete examples**: Put in `code_snippets/[blog-slug]/`
- **Always include**: Comments explaining key lines
- **Follow best practices**: Software-Defined Assets, explicit imports, snake_case

## Metadata

Include frontmatter at the top of each post:

```yaml
---
title: "Your Title Here"
slug: your-slug-here
date: YYYY-MM-DD
author: [Name]
tags: [tag1, tag2, tag3]
category: Engineering
status: draft
target_audience: intermediate
estimated_read_time: 15min
---
```

## Target Audience

- Intermediate to advanced data practitioners
- Have complex orchestration needs
- Already invested in modern data stack
- Care about engineering excellence

## Cursor AI Assistance

The `.cursorrules` file guides Cursor AI to:
- Follow Dagster code conventions
- Use appropriate writing style and tone
- Structure content according to the template
- Organize code snippets properly
- Maintain technical depth and credibility

## Resources

- [Dagster Blog](https://dagster.io/blog)
- [Dagster Documentation](https://docs.dagster.io)
- [Dagster GitHub](https://github.com/dagster-io/dagster)

