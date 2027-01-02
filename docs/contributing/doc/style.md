<!--
- Licensed to the Apache Software Foundation (ASF) under one or more
- contributor license agreements.  See the NOTICE file distributed with
- this work for additional information regarding copyright ownership.
- The ASF licenses this file to You under the Apache License, Version 2.0
- (the "License"); you may not use this file except in compliance with
- the License.  You may obtain a copy of the License at
-
-   http://www.apache.org/licenses/LICENSE-2.0
-
- Unless required by applicable law or agreed to in writing, software
- distributed under the License is distributed on an "AS IS" BASIS,
- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
- See the License for the specific language governing permissions and
- limitations under the License.
-->

# Documentation Style Guide

This guide defines how contributors, reviewers, and AI tools write and review Apache Kyuubi documentation.

The documentation is in `docs` and uses Markdown with [MyST](https://myst-parser.readthedocs.io/) extension.

Every rule is a "should" unless it says "must":

- **Must** marks a requirement. Fix the text before you merge it.
- **Should** marks a strong default. Depart from it only when the page becomes clearer.

## Page Structure

- A page must have the Apache Software Foundation (ASF) license header at the top of the file.
- A page must have one purpose. Common purposes are:
  - **Guide:** steps to complete a task.
  - **Reference:** facts to look up, such as settings or REST endpoints.
  - **Concept:** an explanation of how something works and when to use it.
- A page must have one H1 title, followed by one to three sentences that say what the page covers and who needs it.
- A page must be listed in the `toctree` of the nearest `index.md`.
- A page should put the common case first, then options, exceptions, and background.
- A guide page should follow this order: requirements, steps, how to check the result, next steps.

## Language

- Use simple words, such as "use" instead of "utilize" and "to" instead of "in order to".
- Use short sentences, aiming for 25 words or fewer in each.
- Write one idea per sentence and one topic per paragraph.
- Use active voice, such as "The server launches the engine" instead of "The engine is launched by the server".
- Use present tense, such as "The command returns a list" instead of "The command will return a list".
- Use American English spelling, such as "behavior" instead of "behaviour" and "optimize" instead of "optimise".
- Address the reader as "you", such as "You can set the port" instead of "Users can set the port".
- Start each step with a verb, such as "Install a JRE" instead of "The JRE needs to be installed".
- Use "must" for requirements, "should" for recommendations, "can" for options, and "might" for possibilities.
- Do not use idioms, jokes, or marketing claims. Write "runs SQL queries" instead of "supercharges your SQL".
- Do not use Latin abbreviations. Use "for example" instead of "e.g." and "that is" instead of "i.e."
- Do not use words that add no meaning, such as "please", "simply", "just", "easily", and "note that".
- Do not use words that become outdated, such as "currently", "new", or "recently". Name the version instead.
- Explain an abbreviation when you first use it on a page, unless it is common, such as SQL, JDBC, or HTTP.
- Use one term for one thing. For example, do not write "settings" in one place and "configuration keys" in another.
- Use "Apache Kyuubi" for the first mention in the body text of a page and "Kyuubi" after that.
- Write product names as their owners do, such as ZooKeeper, Kubernetes, PostgreSQL, and macOS.

## Headings

- Use Title Case with minor words in lowercase, such as "Connect to a Server".
- Keep the original case of code and setting names, such as "Edit `kyuubi-defaults.conf`".
- Start a task heading with a verb, such as "Configure Kerberos".
- Use a noun phrase that names the content for other headings, such as "Engine Share Levels".
- Do not use questions as headings.
- Do not skip levels, and do not number headings.
- Use H1 to H3, and H4 only on reference pages with a repeated structure, such as the REST API.
- Do not use "Kyuubi" in a heading unless it is part of a name, such as "Kyuubi Beeline", or prevents confusion.
- Do not put links in headings.

## Paragraphs and Line Breaks

- Do not wrap lines at a fixed width.
- Start each sentence in a paragraph on a new line, so that a change to one sentence stays a one-line diff.
- Separate paragraphs, lists, tables, and code blocks with a blank line.

## Lists and Tables

- Use a numbered list when order matters. Use a bulleted list when it does not.
- Use the same grammatical form for items in a list. Write "install, run" instead of "install, running".
- Use a table to compare items that share two or more properties. Otherwise, use a list.
- Keep table cells short. Move long explanations and code blocks out of the table.

## Code

- Use code blocks with a language, such as `sql`, `yaml`, or `python`.
- Use `bash` instead of `sh` or `shell`. Use `text` for logs and plain output.
- Use `bash` without a prompt for commands without output:

  ```bash
  cd docs
  make html
  ```
- Use `console` with a `$ ` prompt when you show commands together with their output.

  ```console
  $ bin/kyuubi status
  Kyuubi is running (pid: 12345)
  ```
- Use examples that work when copied, after the reader replaces the placeholders.
- Use placeholders such as `<host>` and explain each one. In text, use backticks, otherwise the website hides them.
- Use only fake passwords, tokens, host names, and paths in examples. Real values must not appear.
- Use inline code for commands, file names, settings, values, and class names.
- Do not use inline code for emphasis or product names.

## Notes and Warnings

- Use GitHub alerts instead of MyST directives such as `{note}`. They render on both GitHub and the website:

  ```markdown
  > [!WARNING]
  > This command deletes all session data.
  ```
- Choose the type by its effect on the reader:
  - `NOTE`: useful extra information.
  - `TIP`: an easier or faster way.
  - `IMPORTANT`: information needed to succeed.
  - `WARNING`: a risk of failure or unexpected behavior.
  - `CAUTION`: a risk of data loss or a security problem.
- Keep an alert to one to three sentences. Do not put two alerts next to each other.
- Put requirements and steps in the main text, not in an alert.

## MyST and HTML

- Markdown is the default. Use MyST for features that Markdown does not have, such as `toctree` and `versionadded`.
- Code blocks and MyST directives must use a backtick fence instead of a colon fence:

  ````markdown
  ```{versionadded} 1.11.0
  ```
  ````
- Text should use `{{ release }}` for the current Kyuubi version.
- Code blocks that need `{{ release }}` should use a `parsed-literal` directive.
- Pages must not use raw HTML, except for the license header comment and `<br/>` in table cells.

## Links

- Link text must describe the target. Write "Build the documentation" instead of "here", "this page", or a bare URL.
- Link paths to other pages must be relative and point to the `.md` file, such as `[Build the documentation](build.md)`.
- Link to a section with its heading anchor, such as `build.md#view-locally`, instead of a MyST `(target)=` label.
- Link to official documentation when it is available.
- Link to a specific version when the content depends on it.
- Link to the same target once per section, where it helps the reader most.

## Images

- Use an image only when it explains something better than text, such as an architecture or a user interface.
- Use alt text for every image. The text must say what the image shows.
- Use [draw.io](https://www.drawio.com/) for diagrams. Commit the `.drawio` and PNG files to `docs/imgs`.
- Do not use screenshots of code, commands, or logs. Use a code block.

## Accuracy and Maintenance

- Commands, settings, defaults, and versions must match the source code.
- Documentation should change in the same pull request as the behavior it describes.
- Changes to generated pages should come from source code and the scripts in `dev/gen` instead of direct edits.
- Published pages must not contain "TODO" sections. Create an issue instead.
- Copied content must name its source and follow the [ASF 3rd Party License Policy](https://www.apache.org/legal/resolved.html).

## Check Your Changes

1. Run `dev/reformat` to format the Markdown files.
2. [Build the documentation](build.md). The build fails on warnings, such as broken links between pages.
3. Read the changed pages both as Markdown and as HTML.
4. Run the commands that you added or changed.

## Review with AI

Give an AI tool this guide and the files to check.
Replace `<file>` with the path to a Markdown file in `docs`:

```text
Review <file> against docs/contributing/doc/style.md.
Follow the "Review with AI" section.
```

An AI reviewer must follow these rules:

- Do not edit files unless asked.
- Skip pages that have a `DO NOT MODIFY` comment at the top.
- Read the whole page first, and identify its purpose and reader.
- Report problems in this order: incorrect or missing information, structure, unclear language, formatting.
- Report a repeated problem once, with all its locations.
- Give the file and line, **Must** or **Should**, the guide section, the reason, and the replacement for each problem.
- Check facts against the source code.
- Say so when you cannot confirm a fact or the meaning is unclear. Do not guess.

## More Guidance

This guide takes priority over other style guides.
If it does not answer your question, use these guides in the following order:

1. [Google developer documentation style guide](https://developers.google.com/style)
2. [Apple Style Guide](https://help.apple.com/applestyleguide/)
3. [Red Hat supplementary style guide](https://redhat-documentation.github.io/supplementary-style-guide/)

