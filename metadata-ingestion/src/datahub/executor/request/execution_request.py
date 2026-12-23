# Copyright 2021 Acryl Data, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
from datetime import datetime
from typing import Callable, Optional, Union

from pydantic import BaseModel

ExecutionProgressCallback = Callable[[str], None]
SubprocessStartedCallback = Callable[[int], None]


class ExecutionRequest(BaseModel):
    # Optional executor id to target. Fallbacks back the default (local) executor.
    executor_id: str = "default"

    # Optional run execution id provided by the caller
    exec_id: Union[str, None] = None

    # The name of the task to be executed
    name: str

    # Arguments to provide the task to be executed
    args: dict

    # Callback to report progress.
    progress_callback: Optional[ExecutionProgressCallback] = None

    # Called with the pid of the ingestion subprocess once it has started, before
    # it is monitored, so the caller can watch it while the run is in progress.
    # That process is a wrapper and the ingestion CLI runs in a child of it, so
    # watch the whole process tree, not just this pid. Called on the thread that
    # runs the task, and monitoring waits for it, so it must return quickly. An
    # Exception it raises is logged and does not fail the run.
    subprocess_started_callback: Optional[SubprocessStartedCallback] = None

    # Set by the reporting executor
    start_time: Optional[datetime] = None

    @property
    def start_time_ms(self) -> int:
        if self.start_time:
            return int(self.start_time.timestamp() * 1000)
        else:
            return 0
