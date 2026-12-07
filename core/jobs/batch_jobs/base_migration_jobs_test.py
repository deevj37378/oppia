# coding: utf-8
#
# Copyright 2026 The Oppia Authors. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS-IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for jobs.batch_jobs.base_migration_jobs."""

from __future__ import annotations

from core import feconf, utils
from core.domain import skill_domain
from core.jobs import base_jobs, job_test_utils
from core.jobs.batch_jobs import skill_migration_jobs
from core.platform import models

from apache_beam import runners
from apache_beam.testing import test_pipeline
from typing import Dict, Final, Type

MYPY = False
if MYPY:  # pragma: no cover
    from mypy_imports import datastore_services, skill_models

(skill_models,) = models.Registry.import_models([models.Names.SKILL])

datastore_services = models.Registry.import_datastore_services()


class MigrateVersionedModelJobBaseTests(job_test_utils.PipelinedTestBase):
    """Checks the guarantees that every migration job inherits from the base
    class, using the skill jobs as the example.
    """

    SKILL_ID: Final = 'skill_1'

    def setUp(self) -> None:
        super().setUp()
        skill_summary_model = self.create_model(
            skill_models.SkillSummaryModel,
            id=self.SKILL_ID,
            description='description',
            misconception_count=0,
            language_code='cs',
            skill_model_last_updated=utils.get_current_utc_datetime(),
            skill_model_created_on=utils.get_current_utc_datetime(),
            version=1,
        )
        skill_summary_model.update_timestamps()
        skill_summary_model.put()
        skill_model = self.create_model(
            skill_models.SkillModel,
            id=self.SKILL_ID,
            description='description',
            misconceptions_schema_version=(
                feconf.CURRENT_MISCONCEPTIONS_SCHEMA_VERSION
            ),
            rubric_schema_version=4,
            rubrics=[
                {'difficulty': 'Easy', 'explanations': ['a\nb']},
                {'difficulty': 'Medium', 'explanations': ['a&nbsp;b']},
                {'difficulty': 'Hard', 'explanations': ['a&nbsp;b']},
            ],
            language_code='cs',
            skill_contents_schema_version=(
                feconf.CURRENT_SKILL_CONTENTS_SCHEMA_VERSION
            ),
            skill_contents={
                'explanation': {'content_id': 'content_id', 'html': ''},
                'recorded_voiceovers': {
                    'voiceovers_mapping': {'content_id': {}}
                },
                'written_translations': {
                    'translations_mapping': {'content_id': {}}
                },
            },
            next_misconception_id=2,
            all_questions_merged=False,
        )
        skill_model.update_timestamps()
        skill_model.commit(
            feconf.SYSTEM_COMMITTER_ID,
            'Create skill',
            [{'cmd': skill_domain.CMD_CREATE_NEW}],
        )

    def _run_job_to_completion(
        self, job_class: Type[base_jobs.JobBase]
    ) -> None:
        """Runs the job in a pipeline of its own, so that one test can run
        several jobs one after the other.

        Args:
            job_class: type(JobBase). The job to run.
        """
        with test_pipeline.TestPipeline(
            runner=runners.DirectRunner(), options=self.pipeline.options
        ) as pipeline:
            job_class(pipeline).run()
        # Beam writes do not go through the NDB context cache, so it has to be
        # cleared. Otherwise the tests would read the old cached models.
        with datastore_services.get_ndb_context() as ndb_context:
            ndb_context.clear_cache()

    # Here we use object because the model dicts hold values of many different
    # types, and the tests only compare them for equality.
    def _get_all_stored_skill_data(self) -> Dict[str, Dict[str, object]]:
        """Returns the contents of every skill-related model, including
        timestamps.

        Returns:
            dict(str, dict). The model contents, keyed by class name and ID.
        """
        # Here we use object because the model dicts hold values of many different
        # types, and the tests only compare them for equality.
        stored_data: Dict[str, Dict[str, object]] = {}
        for model_class in (
            skill_models.SkillModel,
            skill_models.SkillSummaryModel,
            skill_models.SkillSnapshotMetadataModel,
            skill_models.SkillSnapshotContentModel,
            skill_models.SkillCommitLogEntryModel,
        ):
            for model in model_class.get_all():
                stored_data['%s:%s' % (model_class.__name__, model.id)] = (
                    model.to_dict()
                )
        return stored_data

    def test_dry_run_does_not_write_to_the_datastore(self) -> None:
        data_before = self._get_all_stored_skill_data()

        self._run_job_to_completion(skill_migration_jobs.AuditSkillMigrationJob)

        self.assertEqual(self._get_all_stored_skill_data(), data_before)

    def test_running_the_job_twice_creates_only_one_new_version(self) -> None:
        self._run_job_to_completion(skill_migration_jobs.MigrateSkillJob)
        data_after_first_run = self._get_all_stored_skill_data()
        self.assertEqual(skill_models.SkillModel.get(self.SKILL_ID).version, 2)

        self._run_job_to_completion(skill_migration_jobs.MigrateSkillJob)

        self.assertEqual(
            self._get_all_stored_skill_data(), data_after_first_run
        )

    def test_migration_leaves_existing_snapshots_unchanged(self) -> None:
        data_before = self._get_all_stored_skill_data()
        content_key = 'SkillSnapshotContentModel:%s-1' % self.SKILL_ID
        metadata_key = 'SkillSnapshotMetadataModel:%s-1' % self.SKILL_ID

        self._run_job_to_completion(skill_migration_jobs.MigrateSkillJob)

        data_after = self._get_all_stored_skill_data()
        # Make sure that the job did run and added a second version.
        self.assertIn(
            'SkillSnapshotContentModel:%s-2' % self.SKILL_ID, data_after
        )
        self.assertEqual(data_after[content_key], data_before[content_key])
        self.assertEqual(data_after[metadata_key], data_before[metadata_key])
