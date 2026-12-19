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

source_suffix = {".md": "markdown"}


def get_project_version() -> str:
    pom = ElementTree.parse(Path(__file__).resolve().parent.parent / "pom.xml")
    project_version = pom.findtext("{*}version", default="").strip()
    if not project_version:
        raise ValueError("Project version not found!")
    return project_version

# -- Project information -----------------------------------------------------

project = "Kyuubi"

copyright = "%Y The Apache Software Foundation, Licensed under the Apache License, Version 2.0"


author = "Apache Kyuubi Community"

version = get_project_version()
release = version


# -- General configuration ---------------------------------------------------

extensions = [
    "myst_parser",
    "sphinx_copybutton",
    "sphinx_togglebutton",
    "notfound.extension",
]

myst_enable_extensions = [
    "colon_fence",
    "substitution"
]

myst_substitutions = {
    "release": release
}

myst_heading_anchors = 5

exclude_patterns = ["requirements.txt", "_build", "Thumbs.db", ".DS_Store"]

# -- Options for HTML output -------------------------------------------------

html_theme = "sphinx_book_theme"
html_theme_options = {
    "repository_url": "https://github.com/apache/kyuubi",
    "use_repository_button": True,
    "use_edit_page_button": True,
    "use_download_button": True,
    "use_fullscreen_button": True,
    "repository_branch": "master",
    "path_to_docs": "docs",
    "home_page_in_toc": False,
    "show_navbar_depth": 1,
    "show_toc_level": 2,
    "announcement": f"&#129418; Welcome to Kyuubi’s online documentation &#x2728;, v{release}",
    "toc_title": "",
}

html_logo = "imgs/logo.png"
html_favicon = "imgs/logo_red_short.png"
html_title = "Apache Kyuubi"

html_static_path = ["_static"]
html_css_files = ["css/custom.css"]
