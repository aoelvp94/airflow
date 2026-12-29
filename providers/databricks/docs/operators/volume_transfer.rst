 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _howto/operator:LocalFilesystemToDatabricksVolumeOperator:

Transfer files to and from Unity Catalog volumes
================================================

:class:`~airflow.providers.databricks.transfers.volume.LocalFilesystemToDatabricksVolumeOperator` and
:class:`~airflow.providers.databricks.transfers.volume.DatabricksVolumeToLocalFilesystemOperator`
move files between the worker's local filesystem and Databricks Unity Catalog volumes with the
`Files API <https://docs.databricks.com/api/workspace/files>`_.

Volume paths use the form ``/Volumes/<catalog>/<schema>/<volume>/<path>``. Both operators stream
file contents, so large files are not loaded into memory. The Files API accepts uploads of up to
5 GiB per file.

Upload a local file
-------------------

If ``volume_path`` ends with ``/``, the local file name is appended. Set
``create_parent_directory=True`` to create the destination directory first. The operator returns
the destination volume path.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_volume_transfer.py
    :language: python
    :start-after: [START howto_transfer_local_to_databricks_volume]
    :end-before: [END howto_transfer_local_to_databricks_volume]

Download a volume file
----------------------

If ``local_path`` is an existing directory or ends with a path separator, the volume file name is
appended. The download is written to a temporary file and moved into place when complete.
The operator returns the local path.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_volume_transfer.py
    :language: python
    :start-after: [START howto_transfer_databricks_volume_to_local]
    :end-before: [END howto_transfer_databricks_volume_to_local]

Wait for a file
---------------

:class:`~airflow.providers.databricks.sensors.volume.DatabricksVolumeFileSensor` succeeds once a
file exists in a volume. It checks the file metadata with a ``HEAD`` request.
