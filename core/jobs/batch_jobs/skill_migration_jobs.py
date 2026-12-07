# coding: utf-8
#
# Copyright 2021 The Oppia Authors. All Rights Reserved.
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

"""Jobs used for migrating the skill models."""

from __future__ import annotations

from core import feconf
from core.domain import skill_domain, skill_fetchers, skill_services
from core.jobs.batch_jobs import base_migration_jobs
from core.platform import models

from typing import Optional

MYPY = False
if MYPY:  # pragma: no cover
    from mypy_imports import skill_models

(skill_models,) = models.Registry.import_models([models.Names.SKILL])


class MigrateSkillJob(
    base_migration_jobs.MigrateVersionedModelJobBase[
        skill_models.SkillModel,
        skill_models.SkillSummaryModel,
        skill_domain.Skill,
        skill_domain.SkillChange,
    ]
):
    """Job that migrates skill models."""

    MODEL_CLASS = skill_models.SkillModel
    SUMMARY_MODEL_CLASS = skill_models.SkillSummaryModel
    CHANGE_CLASS = skill_domain.SkillChange
    RESULT_LABEL = 'SKILL'
    SCHEMA_VERSION_FIELDS = [
        base_migration_jobs.SchemaVersionField(
            model_field='skill_contents_schema_version',
            description='skill content',
            current_version=feconf.CURRENT_SKILL_CONTENTS_SCHEMA_VERSION,
            migrate_cmd=(
                skill_domain.CMD_MIGRATE_CONTENTS_SCHEMA_TO_LATEST_VERSION
            ),
        ),
        base_migration_jobs.SchemaVersionField(
            model_field='misconceptions_schema_version',
            description='skill misconceptions',
            current_version=feconf.CURRENT_MISCONCEPTIONS_SCHEMA_VERSION,
            migrate_cmd=(
                skill_domain.CMD_MIGRATE_MISCONCEPTIONS_SCHEMA_TO_LATEST_VERSION
            ),
        ),
        base_migration_jobs.SchemaVersionField(
            model_field='rubric_schema_version',
            description='skill rubrics',
            current_version=feconf.CURRENT_RUBRIC_SCHEMA_VERSION,
            migrate_cmd=(
                skill_domain.CMD_MIGRATE_RUBRICS_SCHEMA_TO_LATEST_VERSION
            ),
        ),
    ]

    @classmethod
    def get_domain_object(
        cls, model: skill_models.SkillModel
    ) -> skill_domain.Skill:
        """Converts the skill model into a migrated Skill domain object.

        Args:
            model: SkillModel. The skill model.

        Returns:
            Skill. The migrated skill.
        """
        return skill_fetchers.get_skill_from_model(model)

    @classmethod
    def populate_model(
        cls, model: skill_models.SkillModel, domain_object: skill_domain.Skill
    ) -> skill_models.SkillModel:
        """Copies the migrated skill back into the skill model.

        Args:
            model: SkillModel. The skill model.
            domain_object: Skill. The migrated skill.

        Returns:
            SkillModel. The updated skill model.
        """
        return skill_services.populate_skill_model_fields(model, domain_object)

    @classmethod
    def compute_summary_model(
        cls,
        domain_object: skill_domain.Skill,
        summary_model: Optional[skill_models.SkillSummaryModel],
    ) -> skill_models.SkillSummaryModel:
        """Computes the updated skill summary model.

        Args:
            domain_object: Skill. The migrated skill.
            summary_model: SkillSummaryModel|None. The skill summary model.

        Returns:
            SkillSummaryModel. The updated skill summary model.
        """
        skill_summary = skill_services.compute_summary_of_skill(domain_object)
        skill_summary.version += 1
        return skill_services.populate_skill_summary_model_fields(
            summary_model, skill_summary
        )


class AuditSkillMigrationJob(MigrateSkillJob):
    """Job that audits migrated Skill models. It runs the same migration as
    MigrateSkillJob but does not save anything.
    """

    DRY_RUN = True
