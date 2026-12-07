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

"""Base classes for the jobs that migrate versioned models to the latest
schema versions.
"""

from __future__ import annotations

import logging

from core import feconf
from core.domain import change_domain
from core.jobs import base_jobs
from core.jobs.io import ndb_io
from core.jobs.transforms import job_result_transforms, results_transforms
from core.jobs.types import job_run_result
from core.platform import models

import apache_beam as beam
import result
from typing import (
    Dict,
    Generic,
    Iterable,
    List,
    NamedTuple,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Type,
    TypedDict,
    TypeVar,
)

MYPY = False
if MYPY:  # pragma: no cover
    from mypy_imports import base_models, datastore_services

(base_models,) = models.Registry.import_models([models.Names.BASE_MODEL])

datastore_services = models.Registry.import_datastore_services()


class ValidatableDomainObject(Protocol):
    """A domain object that can validate itself."""

    def validate(self) -> None:
        """Validates the domain object."""


ModelT = TypeVar('ModelT', bound='base_models.VersionedModel')
SummaryModelT = TypeVar('SummaryModelT', bound='base_models.BaseModel')
DomainT = TypeVar('DomainT', bound=ValidatableDomainObject)
ChangeT = TypeVar('ChangeT', bound=change_domain.BaseChange)


class SchemaVersionField(NamedTuple):
    """A versioned field of a storage model.

    Attributes:
        model_field: str. The name of the schema version field on the model,
            e.g. 'rubric_schema_version'.
        description: str. A short name used in the commit message, e.g.
            'skill rubrics'.
        current_version: int. The latest schema version, from feconf.
        migrate_cmd: str. The change command that records the migration.
    """

    model_field: str
    description: str
    current_version: int
    migrate_cmd: str


class MigratedObjects(
    TypedDict, Generic[ModelT, SummaryModelT, DomainT, ChangeT]
):
    """Everything needed to save one migrated entity."""

    model: ModelT
    summary_model: Optional[SummaryModelT]
    domain_object: DomainT
    changes: List[ChangeT]


class MigrateVersionedModelJobBase(
    base_jobs.JobBase, Generic[ModelT, SummaryModelT, DomainT, ChangeT]
):
    """Base class for jobs that migrate a versioned model (and its summary
    model) to the latest schema versions.

    Subclasses point to their storage models, change class and schema version
    fields, and implement the small hooks below. All the Beam pipeline logic
    lives here. The class name ends with "Base", so JobMetaclass does not
    register it as a runnable job.

    Set DRY_RUN = True in a subclass to get the audit version of the job, which
    runs the whole migration and reports the results without saving anything.
    """

    MODEL_CLASS: Type[ModelT]
    SUMMARY_MODEL_CLASS: Optional[Type[SummaryModelT]] = None
    CHANGE_CLASS: Type[ChangeT]
    # Prefix of the job output, e.g. 'SKILL' gives 'SKILL MIGRATED SUCCESS: 1'.
    RESULT_LABEL: str
    SCHEMA_VERSION_FIELDS: Sequence[SchemaVersionField]
    DRY_RUN: bool = False

    # Hooks for subclasses.

    @classmethod
    def get_domain_object(cls, model: ModelT) -> DomainT:
        """Converts the model into a domain object. The fetchers do the actual
        schema upgrade while doing this.

        Args:
            model: ModelT. The storage model.

        Raises:
            NotImplementedError. The subclass does not implement this.
        """
        raise NotImplementedError(
            'Subclasses of MigrateVersionedModelJobBase must implement '
            'get_domain_object().'
        )

    @classmethod
    def validate_domain_object(cls, domain_object: DomainT) -> None:
        """Validates the migrated domain object. Override this if the entity
        needs extra checks.

        Args:
            domain_object: DomainT. The migrated domain object.
        """
        domain_object.validate()

    @classmethod
    def populate_model(cls, model: ModelT, domain_object: DomainT) -> ModelT:
        """Copies the migrated domain object back into the model.

        Args:
            model: ModelT. The storage model.
            domain_object: DomainT. The migrated domain object.

        Raises:
            NotImplementedError. The subclass does not implement this.
        """
        raise NotImplementedError(
            'Subclasses of MigrateVersionedModelJobBase must implement '
            'populate_model().'
        )

    @classmethod
    def compute_summary_model(
        cls,
        domain_object: DomainT,
        summary_model: Optional[SummaryModelT],
    ) -> SummaryModelT:
        """Computes the updated summary model. Only called when
        SUMMARY_MODEL_CLASS is set.

        Args:
            domain_object: DomainT. The migrated domain object.
            summary_model: SummaryModelT|None. The existing summary model.

        Raises:
            NotImplementedError. The subclass does not implement this.
        """
        raise NotImplementedError(
            'Subclasses of MigrateVersionedModelJobBase with a summary model '
            'must implement compute_summary_model().'
        )

    @classmethod
    def get_additional_models(
        cls, unused_model: ModelT
    ) -> Dict[str, base_models.BaseModel]:
        """Returns extra models needed when committing, e.g. a rights model.

        Args:
            unused_model: ModelT. The storage model.

        Returns:
            dict(str, BaseModel). The additional models.
        """
        return {}

    # Shared logic.

    @classmethod
    def _migrate_model(
        cls, model_id: str, model: ModelT
    ) -> result.Result[Tuple[str, DomainT], Tuple[str, Exception]]:
        """Migrates one model into a validated domain object.

        Args:
            model_id: str. The ID of the model.
            model: ModelT. The model to migrate.

        Returns:
            Result((str, DomainT), (str, Exception)). The domain object when
            the migration worked, and the exception otherwise.
        """
        try:
            domain_object = cls.get_domain_object(model)
            cls.validate_domain_object(domain_object)
        except Exception as e:
            logging.exception(e)
            return result.Err((model_id, e))

        return result.Ok((model_id, domain_object))

    @classmethod
    def _generate_changes(
        cls, model_id: str, model: ModelT
    ) -> Iterable[Tuple[str, ChangeT]]:
        """Yields one change object for every schema version field that is
        older than the latest version.

        Args:
            model_id: str. The ID of the model.
            model: ModelT. The model to check.

        Yields:
            (str, ChangeT). The model ID and the change object.
        """
        for field in cls.SCHEMA_VERSION_FIELDS:
            from_version: int = getattr(model, field.model_field)
            if from_version < field.current_version:
                yield (
                    model_id,
                    cls.CHANGE_CLASS(
                        {
                            'cmd': field.migrate_cmd,
                            'from_version': from_version,
                            'to_version': field.current_version,
                        }
                    ),
                )

    @classmethod
    def _get_commit_message(cls) -> str:
        """Returns the commit message for the migration.

        Returns:
            str. For example 'Update skill rubrics schema version to 5.'.
        """
        return 'Update %s.' % ' and '.join(
            '%s schema version to %d'
            % (field.description, field.current_version)
            for field in cls.SCHEMA_VERSION_FIELDS
        )

    @classmethod
    def _compute_models_to_put(
        cls,
        objects: MigratedObjects[ModelT, SummaryModelT, DomainT, ChangeT],
    ) -> List[base_models.BaseModel]:
        """Builds every model that has to be saved for one migrated entity.

        Args:
            objects: MigratedObjects. The model, summary model, migrated
                domain object and changes of one entity.

        Returns:
            list(BaseModel). The models to put into the datastore.
        """
        model = objects['model']
        updated_model = cls.populate_model(model, objects['domain_object'])
        change_dicts = [change.to_dict() for change in objects['changes']]
        with datastore_services.get_ndb_context():
            models_to_put = updated_model.compute_models_to_commit(
                feconf.MIGRATION_BOT_USERNAME,
                feconf.COMMIT_TYPE_EDIT,
                cls._get_commit_message(),
                change_dicts,
                cls.get_additional_models(model),
            )
        models_to_put_values: List[base_models.BaseModel] = []
        for model_to_put in models_to_put.values():
            # Here, we are narrowing down the type from object to BaseModel.
            assert isinstance(model_to_put, base_models.BaseModel)
            models_to_put_values.append(model_to_put)
        datastore_services.update_timestamps_multi(models_to_put_values)

        if cls.SUMMARY_MODEL_CLASS is not None:
            models_to_put_values.append(
                cls.compute_summary_model(
                    objects['domain_object'], objects['summary_model']
                )
            )
        return models_to_put_values

    def _migrate_all_models(
        self,
    ) -> Tuple[
        beam.PCollection[
            MigratedObjects[ModelT, SummaryModelT, DomainT, ChangeT]
        ],
        beam.PCollection[job_run_result.JobRunResult],
    ]:
        """Loads all models, migrates them and reports the results.

        Returns:
            (PCollection, PCollection). The entities that need to be saved,
            and the job run results.
        """
        label = self.RESULT_LABEL
        unmigrated_models = (
            self.pipeline
            | 'Get all non-deleted models'
            >> ndb_io.GetModels(self.MODEL_CLASS.get_all())
            # Pylint disable is needed because pylint is not able to correctly
            # detect that the value is passed through the pipe.
            | 'Add model ID'
            >> beam.WithKeys(  # pylint: disable=no-value-for-parameter
                lambda model: model.id
            )
        )

        all_migration_results = (
            unmigrated_models
            | 'Transform and migrate model'
            >> beam.MapTuple(self._migrate_model)
        )
        migration_job_run_results = (
            all_migration_results
            | 'Generate results for migration'
            >> job_result_transforms.ResultsToJobRunResults(
                '%s PROCESSED' % label
            )
        )
        migrated_domain_objects = (
            all_migration_results
            | 'Filter migration results'
            >> results_transforms.DrainResultsOnError()
            | 'Unwrap ok' >> beam.Map(lambda result_item: result_item.unwrap())
        )
        changes = unmigrated_models | 'Generate changes' >> beam.FlatMapTuple(
            self._generate_changes
        )

        grouped_inputs = {
            'model': unmigrated_models,
            'domain_object': migrated_domain_objects,
            'changes': changes,
        }
        if self.SUMMARY_MODEL_CLASS is not None:
            grouped_inputs['summary_model'] = (
                self.pipeline
                | 'Get all non-deleted summary models'
                >> ndb_io.GetModels(self.SUMMARY_MODEL_CLASS.get_all())
                | 'Add summary model ID'
                >> beam.WithKeys(  # pylint: disable=no-value-for-parameter
                    lambda summary_model: summary_model.id
                )
            )

        grouped_objects = (
            grouped_inputs
            | 'Merge objects' >> beam.CoGroupByKey()
            | 'Get rid of ID'
            >> beam.Values()  # pylint: disable=no-value-for-parameter
        )

        objects_to_save = (
            grouped_objects
            | 'Remove unmigrated models'
            >> beam.Filter(
                lambda x: len(x['changes']) > 0 and len(x['domain_object']) > 0
            )
            | 'Reorganize the objects'
            >> beam.Map(
                lambda x: {
                    'model': x['model'][0],
                    'summary_model': (
                        x['summary_model'][0]
                        if x.get('summary_model')
                        else None
                    ),
                    'domain_object': x['domain_object'][0],
                    'changes': list(x['changes']),
                }
            )
        )

        already_migrated_job_run_results = (
            grouped_objects
            | 'Remove migrated models'
            >> beam.Filter(
                lambda x: (
                    len(x['changes']) == 0 and len(x['domain_object']) > 0
                )
            )
            | 'Count previously migrated models'
            >> job_result_transforms.CountObjectsToJobRunResult(
                '%s PREVIOUSLY MIGRATED' % label
            )
        )
        migrated_job_run_results = (
            objects_to_save
            | 'Count migrated models'
            >> job_result_transforms.CountObjectsToJobRunResult(
                '%s MIGRATED' % label
            )
        )

        job_run_results = (
            migration_job_run_results,
            already_migrated_job_run_results,
            migrated_job_run_results,
        ) | 'Flatten job run results' >> beam.Flatten()

        return objects_to_save, job_run_results

    def run(self) -> beam.PCollection[job_run_result.JobRunResult]:
        """Migrates all the models and, unless this is a dry run, saves them.

        Returns:
            PCollection. The results of the migration.
        """
        objects_to_save, job_run_results = self._migrate_all_models()

        if not self.DRY_RUN:
            unused_put_results = (
                objects_to_save
                | 'Generate models to put'
                >> beam.FlatMap(self._compute_models_to_put)
                | 'Put models into the datastore' >> ndb_io.PutModels()
            )

        return job_run_results
