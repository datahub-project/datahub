"""LookerViewFileLoader, include resolution and the view-id cache over a real
temporary project (base project plus one dependency project)."""

import pathlib
from unittest import mock

from datahub.ingestion.source.looker.looker_common import ViewFieldValue
from datahub.ingestion.source.looker.looker_config import LookerConnectionDefinition
from datahub.ingestion.source.looker.looker_dataclasses import (
    LookerConstant,
    LookerModel,
    ProjectInclude,
)
from datahub.ingestion.source.looker.looker_view_id_cache import (
    determine_view_file_path,
)
from datahub.ingestion.source.looker.lookml_config import BASE_PROJECT_NAME
from tests.unit.lookml.conftest import CONNECTION, DEP_PROJECT_NAME, LookMLProject


class TestLookerViewFileLoader:
    def test_loads_views_and_resolves_constants(
        self, lookml_project: LookMLProject
    ) -> None:
        """Constants come from the config (``lookml_constants``) and from the
        manifest; both are substituted into ``sql_table_name``."""
        lookml_project.config.lookml_constants = {"schema_name": "config_schema"}
        path = lookml_project.write(
            "orders.view.lkml",
            "view: orders {\n  sql_table_name: @{schema_name}.@{table_name} ;;\n}\n",
        )
        loader = lookml_project.make_loader(
            {"table_name": LookerConstant(name="table_name", value="orders_tbl")}
        )

        viewfile = lookml_project.load(path, loader)

        assert viewfile is not None
        assert viewfile.connection is CONNECTION
        assert (
            viewfile.views[0]["datahub_transformed_sql_table_name"]
            == "config_schema.orders_tbl"
        )

    def test_non_view_file_extension_is_skipped(
        self, lookml_project: LookMLProject
    ) -> None:
        path = lookml_project.write("data.model.lkml", "connection: my_connection\n")

        assert lookml_project.load(path) is None

    def test_missing_file_is_reported_and_returns_none(
        self, lookml_project: LookMLProject
    ) -> None:
        missing = str(lookml_project.base_folder / "missing.view.lkml")

        assert lookml_project.load(missing) is None
        assert "LKML File Loading Error" in lookml_project.warning_titles()

    def test_unparseable_file_is_reported_and_returns_none(
        self, lookml_project: LookMLProject
    ) -> None:
        path = lookml_project.write("broken.view.lkml", "view: broken {\n")

        assert lookml_project.load(path) is None
        assert "LKML File Parsing Error" in lookml_project.warning_titles()

    def test_file_is_read_from_disk_only_once(
        self, lookml_project: LookMLProject
    ) -> None:
        """The loader caches parsed files: a rewrite on disk is not picked up,
        but the connection passed on each call is still attached."""
        path = lookml_project.write("orders.view.lkml", "view: orders {}\n")
        lookml_project.load(path)

        pathlib.Path(path).write_text("view: orders_changed {}\n")
        other_connection = LookerConnectionDefinition(platform="mysql", default_db="x")
        second = lookml_project.loader.load_viewfile(
            path, BASE_PROJECT_NAME, other_connection, lookml_project.reporter
        )

        assert second is not None
        assert second.views[0]["name"] == "orders"
        assert second.connection is other_connection


class TestResolveIncludes:
    def test_wildcard_include_matches_views_recursively(
        self, lookml_project: LookMLProject
    ) -> None:
        a = lookml_project.write("views/a.view.lkml", "view: a {}\n")
        b = lookml_project.write("views/nested/b.view.lkml", "view: b {}\n")
        model_path = lookml_project.write("data.model.lkml")

        resolved = lookml_project.resolve_includes(
            ["/views/**/*.view.lkml"], model_path
        )

        assert {r.include for r in resolved} == {a, b}
        assert all(r.project == BASE_PROJECT_NAME for r in resolved)

    def test_relative_include_without_extension_is_resolved(
        self, lookml_project: LookMLProject
    ) -> None:
        a = lookml_project.write("models/a.view.lkml", "view: a {}\n")
        model_path = lookml_project.write("models/data.model.lkml")

        resolved = lookml_project.resolve_includes(["a.view"], model_path)

        assert [r.include for r in resolved] == [a]

    def test_dashboard_includes_are_dropped(
        self, lookml_project: LookMLProject
    ) -> None:
        """Dashboards are ingested through the Looker source, so model includes
        pointing at ``*.dashboard.lookml`` files are skipped here."""
        lookml_project.write("weekly.dashboard.lookml")
        a = lookml_project.write("a.view.lkml", "view: a {}\n")
        model_path = lookml_project.write("models/data.model.lkml")

        resolved = lookml_project.resolve_includes(
            ["/weekly.dashboard.lookml", "/a.view.lkml"], model_path
        )

        assert [r.include for r in resolved] == [a]

    def test_dashboards_matched_by_a_wildcard_are_dropped(
        self, lookml_project: LookMLProject
    ) -> None:
        """Regression: the per-file dashboard check only skipped loading, so a
        wildcard such as ``/views/*`` still returned the dashboard files it
        matched as resolved includes."""
        lookml_project.write("views/weekly.dashboard.lookml")
        lookml_project.write("views/daily.dashboard.lkml")
        a = lookml_project.write("views/a.view.lkml", "view: a {}\n")
        model_path = lookml_project.write("data.model.lkml")

        resolved = lookml_project.resolve_includes(["/views/*"], model_path)

        assert {r.include for r in resolved} == {a}

    def test_nested_includes_in_view_files_are_followed(
        self, lookml_project: LookMLProject
    ) -> None:
        parent = lookml_project.write("parent.view.lkml", "view: parent {}\n")
        child = lookml_project.write(
            "child.view.lkml",
            'include: "/parent.view.lkml"\nview: child { extends: [parent] }\n',
        )
        model_path = lookml_project.write("data.model.lkml")

        resolved = lookml_project.resolve_includes(["/child.view.lkml"], model_path)

        assert {r.include for r in resolved} == {child, parent}

    def test_remote_include_resolves_against_dependency_project(
        self, lookml_project: LookMLProject
    ) -> None:
        shared = lookml_project.write(
            "views/shared.view.lkml", "view: shared {}\n", dep=True
        )
        model_path = lookml_project.write("data.model.lkml")

        resolved = lookml_project.resolve_includes(
            [f"//{DEP_PROJECT_NAME}/views/shared.view.lkml"], model_path
        )

        assert resolved == [ProjectInclude(project=DEP_PROJECT_NAME, include=shared)]

    def test_remote_include_for_unknown_project_is_skipped(
        self, lookml_project: LookMLProject
    ) -> None:
        model_path = lookml_project.write("data.model.lkml")

        resolved = lookml_project.resolve_includes(
            ["//not_checked_out/views/x.view.lkml"], model_path
        )

        assert resolved == []

    def test_project_prefixed_local_include_is_resolved(
        self, lookml_project: LookMLProject
    ) -> None:
        # "/{project_name}/path" is treated as "/path" when no such folder exists.
        a = lookml_project.write("views/a.view.lkml", "view: a {}\n")
        model_path = lookml_project.write("data.model.lkml")

        resolved = lookml_project.resolve_includes(
            ["/test_project/views/a.view.lkml"], model_path
        )

        assert [r.include for r in resolved] == [a]

    def test_unresolvable_explicit_include_is_reported(
        self, lookml_project: LookMLProject
    ) -> None:
        model_path = lookml_project.write("data.model.lkml")

        resolved = lookml_project.resolve_includes(
            ["/views/missing.view.lkml"], model_path
        )

        assert resolved == []
        assert "Error Resolving Include" in lookml_project.warning_titles()


class TestLookerModelFromDict:
    def test_explores_from_included_explore_files_are_merged(
        self, lookml_project: LookMLProject
    ) -> None:
        lookml_project.write(
            "sales.explore.lkml", "explore: sales_explore { from: orders }\n"
        )
        model_path = lookml_project.write("data.model.lkml")

        model = LookerModel.from_looker_dict(
            looker_model_dict={
                "connection": "my_connection",
                "includes": ["/*.explore.lkml"],
                "explores": [{"name": "inline_explore"}],
            },
            base_project_name=BASE_PROJECT_NAME,
            root_project_name="test_project",
            base_projects_folders=lookml_project.projects,
            path=model_path,
            source_config=lookml_project.config,
            reporter=lookml_project.reporter,
        )

        assert model.connection == "my_connection"
        assert [e["name"] for e in model.explores] == [
            "inline_explore",
            "sales_explore",
        ]

    def test_local_wildcard_excludes_imported_projects(
        self, lookml_project: LookMLProject
    ) -> None:
        local_view = lookml_project.write(
            "views/events.view.lkml",
            "view: events { sql_table_name: db.raw.events ;; }\n",
        )
        imported_refine = lookml_project.write(
            "imported_projects/foreign/views/events_refine.view.lkml",
            "view: +events { sql_table_name: db.clean.events ;; }\n",
        )
        lookml_project.projects["foreign"] = (
            lookml_project.base_folder / "imported_projects" / "foreign"
        )
        model_path = lookml_project.write("models/data.model.lkml")

        local_resolved = lookml_project.resolve_includes(["/**/*.view"], model_path)
        assert [r.include for r in local_resolved] == [local_view]

        explicit_resolved = lookml_project.resolve_includes(
            ["//foreign/views/*.view"], model_path
        )
        assert explicit_resolved == [
            ProjectInclude(project="foreign", include=imported_refine)
        ]

    def test_wildcard_resolves_project_roots_once_per_include(
        self, lookml_project: LookMLProject
    ) -> None:
        for dep_idx in range(3):
            dep_dir = (
                lookml_project.base_folder / "imported_projects" / f"dep_{dep_idx}"
            )
            dep_dir.mkdir(parents=True, exist_ok=True)
            lookml_project.projects[f"dep_{dep_idx}"] = dep_dir
        lookml_project.write(
            "imported_projects/dep_0/views/f.view.lkml",
            "view: +v0 { sql_table_name: db.clean.v0 ;; }\n",
        )
        model_path = lookml_project.write("models/data.model.lkml")
        for i in range(2):
            lookml_project.write(
                f"views/v{i}.view.lkml",
                f"view: v{i} {{ sql_table_name: db.raw.v{i} ;; }}\n",
            )

        orig_resolve = pathlib.Path.resolve
        resolve_calls = 0

        def counting_resolve(self: pathlib.Path, strict: bool = False) -> pathlib.Path:
            nonlocal resolve_calls
            resolve_calls += 1
            return orig_resolve(self, strict=strict)

        with mock.patch.object(pathlib.Path, "resolve", counting_resolve):
            first = lookml_project.resolve_includes(["/**/*.view"], model_path)
            calls_for_2_files = resolve_calls

        for i in range(2, 6):
            lookml_project.write(
                f"views/v{i}.view.lkml",
                f"view: v{i} {{ sql_table_name: db.raw.v{i} ;; }}\n",
            )

        resolve_calls = 0
        with mock.patch.object(pathlib.Path, "resolve", counting_resolve):
            second = lookml_project.resolve_includes(["/**/*.view"], model_path)
            calls_for_6_files = resolve_calls

        assert len(first) == 2
        assert len(second) == 6
        # Adding 4 local files adds exactly 4 Path.resolve calls (one per file),
        # proving project roots are resolved once per include rather than per file.
        assert calls_for_6_files - calls_for_2_files == 4

    def test_local_wildcard_excludes_nested_dependency_outside_imported_projects(
        self, lookml_project: LookMLProject
    ) -> None:
        local_view = lookml_project.write(
            "views/events.view.lkml",
            "view: events { sql_table_name: db.raw.events ;; }\n",
        )
        nested_dep_refine = lookml_project.write(
            "deps/foreign/views/events_refine.view.lkml",
            "view: +events { sql_table_name: db.clean.events ;; }\n",
        )
        lookml_project.projects["foreign"] = (
            lookml_project.base_folder / "deps" / "foreign"
        )
        model_path = lookml_project.write("models/data.model.lkml")

        local_resolved = lookml_project.resolve_includes(["/**/*.view"], model_path)
        assert [r.include for r in local_resolved] == [local_view]

        explicit_resolved = lookml_project.resolve_includes(
            ["//foreign/views/*.view"], model_path
        )
        assert explicit_resolved == [
            ProjectInclude(project="foreign", include=nested_dep_refine)
        ]

    def test_monorepo_project_dependency_model_resolves_its_own_relative_wildcards(
        self, lookml_project: LookMLProject
    ) -> None:
        proj_a_view = lookml_project.write(
            "projects/a/views/orders.view.lkml",
            "view: orders { sql_table_name: db.a.orders ;; }\n",
        )
        lookml_project.write(
            "projects/a/imported_projects/sub/views/sub.view.lkml",
            "view: sub { sql_table_name: db.sub.sub ;; }\n",
        )
        lookml_project.write(
            "projects/b/views/other.view.lkml",
            "view: other { sql_table_name: db.b.other ;; }\n",
        )
        lookml_project.write(
            "imported_projects/ext/views/ext.view.lkml",
            "view: ext { sql_table_name: db.ext.ext ;; }\n",
        )
        lookml_project.projects["a"] = lookml_project.base_folder / "projects" / "a"
        lookml_project.projects["b"] = lookml_project.base_folder / "projects" / "b"
        model_a_path = lookml_project.write("projects/a/models/sales.model.lkml")
        root_level_model_a = lookml_project.write("projects/a/sales.model.lkml")

        # Relative wildcard from a model inside projects/a keeps projects/a's own views.
        rel_resolved = lookml_project.resolve_includes(
            ["../views/*.view.lkml"], model_a_path
        )
        assert [r.include for r in rel_resolved] == [proj_a_view]

        # A model directly in projects/a/ (not in a subdirectory) also keeps its own views
        # while excluding projects/a/imported_projects/.
        root_level_resolved = lookml_project.resolve_includes(
            ["**/*.view.lkml"], root_level_model_a
        )
        assert [r.include for r in root_level_resolved] == [proj_a_view]

        # Root wildcard from projects/a still excludes sibling dependency projects/b
        # and both root and subproject imported_projects/.
        root_resolved = lookml_project.resolve_includes(
            ["/**/*.view.lkml"], model_a_path
        )
        assert [r.include for r in root_resolved] == [proj_a_view]

    def test_monorepo_symlinked_model_and_remote_nested_wildcard_isolation(
        self, lookml_project: LookMLProject, tmp_path: pathlib.Path
    ) -> None:
        proj_a_view = lookml_project.write(
            "projects/a/views/orders.view.lkml",
            "view: orders { sql_table_name: db.a.orders ;; }\n",
        )
        sub_view = lookml_project.write(
            "projects/a/nested/views/sub.view.lkml",
            "view: sub { sql_table_name: db.sub.sub ;; }\n",
        )
        lookml_project.projects["a"] = lookml_project.base_folder / "projects" / "a"
        lookml_project.projects["sub"] = (
            lookml_project.base_folder / "projects" / "a" / "nested"
        )

        # Symlinked model inside projects/a/models/ still resolves projects/a's own views.
        external_model = tmp_path / "external_sales.model.lkml"
        external_model.write_text('connection: "c"\n')
        models_dir = lookml_project.base_folder / "projects" / "a" / "models"
        models_dir.mkdir(parents=True, exist_ok=True)
        symlink_model = models_dir / "sales.model.lkml"
        symlink_model.symlink_to(external_model)

        symlink_resolved = lookml_project.resolve_includes(
            ["../views/*.view.lkml"], str(symlink_model)
        )
        assert [r.include for r in symlink_resolved] == [proj_a_view]

        # Remote wildcard //a/**/*.view.lkml evaluated from a file inside nested project
        # `sub` must not leak `sub`'s views under project `a`.
        sub_model = lookml_project.write("projects/a/nested/models/sub.model.lkml")
        remote_resolved = lookml_project.resolve_includes(
            ["//a/**/*.view.lkml"], sub_model
        )
        assert remote_resolved == [ProjectInclude(project="a", include=proj_a_view)]
        assert all(r.include != sub_view for r in remote_resolved)

    def test_local_wildcard_excludes_symlinked_imported_project(
        self, lookml_project: LookMLProject, tmp_path: pathlib.Path
    ) -> None:
        local_view = lookml_project.write(
            "views/events.view.lkml",
            "view: events { sql_table_name: db.raw.events ;; }\n",
        )
        external_dep = tmp_path / "external_foreign"
        (external_dep / "views").mkdir(parents=True)
        (external_dep / "views" / "events_refine.view.lkml").write_text(
            "view: +events { sql_table_name: db.clean.events ;; }\n"
        )
        imported_dir = lookml_project.base_folder / "imported_projects"
        imported_dir.mkdir(parents=True, exist_ok=True)
        (imported_dir / "foreign").symlink_to(external_dep)
        model_path = lookml_project.write("models/data.model.lkml")

        local_resolved = lookml_project.resolve_includes(["/**/*.view"], model_path)
        assert [r.include for r in local_resolved] == [local_view]

    def test_wildcard_deduplicates_transitively_included_files_in_topological_order(
        self, lookml_project: LookMLProject
    ) -> None:
        base_view = lookml_project.write(
            "views/orders.view.lkml",
            "view: orders { sql_table_name: raw.orders ;; }\n",
        )
        base_layer = lookml_project.write(
            "refinements/base.layer.lkml",
            'include: "/views/orders.view"\n'
            "view: +orders { sql_table_name: base.orders ;; }\n",
        )
        # Sorts alphabetically before base.layer.lkml, yet depends on it via include:
        analytics_layer = lookml_project.write(
            "refinements/analytics.layer.lkml",
            'include: "/refinements/base.layer.lkml"\n'
            "view: +orders { sql_table_name: analytics.orders ;; }\n",
        )
        model_path = lookml_project.write("models/data.model.lkml")

        resolved = lookml_project.resolve_includes(
            ["/refinements/*.layer.lkml"], model_path
        )
        assert [r.include for r in resolved] == [base_view, base_layer, analytics_layer]

    def test_wildcard_skips_self_model_and_manifests(
        self, lookml_project: LookMLProject
    ) -> None:
        local_view = lookml_project.write(
            "views/orders.view.lkml",
            "view: orders { sql_table_name: raw.orders ;; }\n",
        )
        lookml_project.write("manifest.lkml", 'project_name: "test_project"\n')
        sales_model_path = lookml_project.write(
            "models/sales.model.lkml",
            'connection: "my_connection"\ninclude: "/**/*.lkml"\n',
        )

        model = LookerModel.from_looker_dict(
            looker_model_dict={
                "connection": "my_connection",
                "includes": ["/**/*.lkml"],
                "explores": [],
            },
            base_project_name=BASE_PROJECT_NAME,
            root_project_name="test_project",
            base_projects_folders=lookml_project.projects,
            path=sales_model_path,
            source_config=lookml_project.config,
            reporter=lookml_project.reporter,
        )

        assert [r.include for r in model.resolved_includes] == [local_view]

    def test_loading_viewfile_resolves_includes_lazily(
        self, lookml_project: LookMLProject
    ) -> None:
        base_view = lookml_project.write(
            "views/orders.view.lkml", "view: orders { sql_table_name: raw.orders ;; }\n"
        )
        layer_path = lookml_project.write(
            "refinements/orders.layer.lkml",
            'include: "/views/orders.view"\n'
            "view: +orders { sql_table_name: clean.orders ;; }\n",
        )

        with mock.patch.object(
            LookerModel,
            "resolve_includes",
            wraps=LookerModel.resolve_includes,
        ) as spy:
            viewfile = lookml_project.loader.load_viewfile(
                layer_path,
                BASE_PROJECT_NAME,
                lookml_project.connection,
                lookml_project.reporter,
                allow_any_lkml_file=True,
            )
            assert viewfile is not None
            assert [v["name"] for v in viewfile.views] == ["+orders"]
            assert spy.call_count == 0

            # Only resolves when explicitly requested (e.g., for cross-file extends),
            # and caches across subsequent calls.
            resolved = viewfile.get_resolved_includes()
            assert [r.include for r in resolved] == [base_view]
            assert spy.call_count == 1
            assert viewfile.get_resolved_includes() == resolved
            assert spy.call_count == 1


class TestDetermineViewFilePath:
    def test_returns_path_relative_to_base_folder(self) -> None:
        assert (
            determine_view_file_path("/repo/project", "/repo/project/views/a.view.lkml")
            == "views/a.view.lkml"
        )

    def test_returns_not_available_when_base_folder_does_not_match(self) -> None:
        assert (
            determine_view_file_path("/other", "/repo/views/a.view.lkml")
            == ViewFieldValue.NOT_AVAILABLE.value
        )


class TestLookerViewIdCache:
    def test_finds_view_in_included_file_and_builds_id(
        self, lookml_project: LookMLProject
    ) -> None:
        lookml_project.write("views/orders.view.lkml", "view: orders {}\n")
        base = str(lookml_project.base_folder)

        view_id = lookml_project.view_id_cache.get_looker_view_id("orders", base)

        assert view_id is not None
        assert view_id.project_name == "test_project"
        assert view_id.model_name == "data"
        assert view_id.file_path == "views/orders.view.lkml"
        assert (
            lookml_project.view_id_cache.get_looker_view_id("orders", base) is view_id
        )

    def test_view_from_dependency_project_keeps_that_project_name(
        self, lookml_project: LookMLProject
    ) -> None:
        lookml_project.write("shared.view.lkml", "view: shared {}\n", dep=True)

        view_id = lookml_project.view_id_cache.get_looker_view_id(
            "shared", str(lookml_project.base_folder)
        )

        assert view_id is not None
        assert view_id.project_name == DEP_PROJECT_NAME

    def test_unknown_view_returns_none(self, lookml_project: LookMLProject) -> None:
        lookml_project.write("orders.view.lkml", "view: orders {}\n")

        assert (
            lookml_project.view_id_cache.get_looker_view_id(
                "customers", str(lookml_project.base_folder)
            )
            is None
        )
