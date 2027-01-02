# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

from pathlib import Path
from xml.etree import ElementTree


def get_project_version() -> str:
    pom = ElementTree.parse(Path(__file__).resolve().parent.parent / "pom.xml")
    project_version = pom.findtext("{*}version", default="").strip()
    if not project_version:
        raise ValueError("Project version not found!")
    return project_version


# -- Project information -----------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#project-information

project = "Kyuubi"
author = "Apache Kyuubi Community"
copyright = "%Y The Apache Software Foundation, Licensed under the Apache License, Version 2.0"
version = get_project_version()
release = version

# -- General configuration ---------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#general-configuration

extensions = [
    "myst_parser",
    "notfound.extension",
    "sphinx_copybutton",
    "sphinx_togglebutton",
]
source_suffix = {".md": "markdown"}
exclude_patterns = ["requirements.txt", "_build", "Thumbs.db", ".DS_Store"]

# -- MyST configuration ------------------------------------------------------
# https://myst-parser.readthedocs.io/en/latest/configuration.html

myst_enable_extensions = [
    "alert",
    "colon_fence",
    "substitution",
]
myst_heading_anchors = 5
myst_substitutions = {
    "release": release,
}

# -- Copy button configuration -----------------------------------------------
# https://sphinx-copybutton.readthedocs.io/en/latest/use.html

# Copy only the commands from blocks that show a prompt, without the prompt and the output
copybutton_prompt_text = "$ "
copybutton_line_continuation_character = "\\"
copybutton_here_doc_delimiter = "EOF"

# -- Options for HTML output -------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#options-for-html-output

html_title = "Apache Kyuubi"
html_logo = "imgs/logo.png"
html_favicon = "imgs/logo_red_short.png"

html_static_path = ["_static"]
html_css_files = ["css/custom.css"]

html_theme = "sphinx_book_theme"
html_theme_options = {
    "repository_url": "https://github.com/apache/kyuubi",
    "repository_branch": "master",
    "path_to_docs": "docs",
    "use_repository_button": True,
    "use_edit_page_button": True,
    "use_download_button": True,
    "use_fullscreen_button": True,
    "home_page_in_toc": False,
    "show_navbar_depth": 1,
    "show_toc_level": 2,
    "toc_title": "",
    "announcement": f"&#129418; Welcome to Kyuubi’s online documentation &#x2728;, v{release}",
}
