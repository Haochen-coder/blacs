#####################################################################
#                                                                   #
# /experiment_queue.py                                                         #
#                                                                   #
# Copyright 2013, Monash University                                 #
#                                                                   #
# This file is part of the program BLACS, in the labscript suite    #
# (see http://labscriptsuite.org), and is licensed under the        #
# Simplified BSD License. See the license.txt file in the root of   #
# the project for the full license.                                 #
#                                                                   #
#####################################################################
import queue
import logging
import os
import threading
import time
import datetime
import sys
import shutil
from collections import defaultdict
from tempfile import gettempdir
from binascii import hexlify

from qtutils.qt.QtCore import *
from qtutils.qt.QtGui import *
from qtutils.qt.QtWidgets import *

import zprocess
from labscript_utils.ls_zprocess import ProcessTree
process_tree = ProcessTree.instance()
import labscript_utils.h5_lock, h5py

from qtutils import *

from labscript_utils.qtwidgets.elide_label import elide_label
import numpy as np
from labscript_utils.connections import ConnectionTable, _ensure_str
import labscript_utils.properties

from blacs.tab_base_classes import MODE_MANUAL, MODE_TRANSITION_TO_BUFFERED, MODE_TRANSITION_TO_MANUAL, MODE_BUFFERED, MODE_POST_EXP, MODE_TRANSITION_TO_POST_EXP  
import blacs.plugins as plugins

# CODEX CHANGE START: performance cache A/B diagnostics
from blacs.codex_timing import log_event as _write_timing_event


def _environment_flag(name, default=True):
    """Read one simple boolean environment flag."""
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() not in ('0', 'false', 'no', 'off')


def log_event(logger, event, shot_file=None, **fields):
    """Write queue timing only when diagnostics are explicitly enabled."""
    if _environment_flag('BLACS_CACHE_DIAGNOSTICS', default=False):
        _write_timing_event(logger, event, shot_file, **fields)
# CODEX CHANGE END: performance cache A/B diagnostics


def tempfilename(prefix='BLACS-temp-', suffix='.h5'):
    """Return a filepath appropriate for use as a temporary file"""
    random_hex = hexlify(os.urandom(16)).decode()
    return os.path.join(gettempdir(), prefix + random_hex + suffix)


FILEPATH_COLUMN = 0

# CODEX CHANGE START: performance_hack branch
# These are the only devices validated for the local multishot performance path.
# Other device sets always use the normal HDF5 metadata path.
PERFORMANCE_HACK_DEVICE_NAMES = frozenset((
    'pulseblaster_0',
    'spectrum_awg_808AOD',
))
# CODEX CHANGE END: performance_hack branch

class QueueTreeview(QTreeView):
    def __init__(self,*args,**kwargs):
        QTreeView.__init__(self,*args,**kwargs)
        self.header().setStretchLastSection(True)
        self.setAutoScroll(False)
        self.add_to_queue = None
        self.delete_selection = None
        self._logger = logging.getLogger('BLACS.QueueManager') 

    def keyPressEvent(self,event):
        if event.key() == Qt.Key_Delete:
            event.accept()
            if self.delete_selection:
                self.delete_selection()
        QTreeView.keyPressEvent(self,event)
        
    def dragEnterEvent(self, event):
        if event.mimeData().hasUrls():
            event.accept()
        else:
            event.ignore()

    def dragMoveEvent(self, event):
        if event.mimeData().hasUrls():
            event.setDropAction(Qt.CopyAction)
            event.accept()
        else:
            event.ignore()

    def dropEvent(self, event):
        if event.mimeData().hasUrls():
            event.setDropAction(Qt.CopyAction)
            event.accept()
            
            for url in event.mimeData().urls():
                path = str(url.toLocalFile())
                if path.endswith('.h5') or path.endswith('.hdf5'):
                    self._logger.info('Acceptable file dropped. Path is %s'%path)
                    if self.add_to_queue:
                        self.add_to_queue(str(path))
                    else:
                        self._logger.info('Dropped file not added to queue because there is no access to the neccessary add_to_queue method')
                else:
                    self._logger.info('Invalid file dropped. Path was %s'%path)
        else:
            event.ignore()

class QueueManager(object):
    
    REPEAT_ALL = 0
    REPEAT_LAST = 1

    ICON_REPEAT = ':qtutils/fugue/arrow-repeat'
    ICON_REPEAT_LAST = ':qtutils/fugue/arrow-repeat-once'

    def __init__(self, BLACS, ui):
        self._ui = ui
        self.BLACS = BLACS
        self.last_opened_shots_folder = BLACS.exp_config.get('paths', 'experiment_shot_storage')
        self._manager_running = True
        self._manager_paused = False
        self._manager_repeat = False
        self._manager_repeat_mode = self.REPEAT_ALL
        self.master_pseudoclock = self.BLACS.connection_table.master_pseudoclock

        # CODEX CHANGE START: performance_hack branch
        # Cache metadata when a shot is added to the queue. This moves HDF5
        # metadata reads away from the time between two shots.
        self._performance_shot_metadata = {}
        self._performance_front_panel_data = None
        self._performance_reuse_front_panel = False
        # CODEX CHANGE START: performance cache A/B diagnostics
        self._performance_cache_enabled = _environment_flag(
            'BLACS_PERFORMANCE_CACHE', default=True
        )
        self._diagnostic_preload_count = int(
            os.environ.get('BLACS_DIAGNOSTIC_PRELOAD_COUNT', '0').strip() or 0
        )
        self._diagnostic_preload_received = 0
        # CODEX CHANGE END: performance cache A/B diagnostics
        # CODEX CHANGE END: performance_hack branch

        # CODEX CHANGE START: diag_submission_breakdown -- connection table cache
        # Every file in one compiled batch shares the same hardware wiring (the
        # 'connection table' HDF5 dataset), only shot-specific parameter VALUES
        # differ elsewhere in the file. Measured cost of re-parsing+re-comparing
        # it for every submission was ~16.5ms/shot (see
        # codex_tests/.../submission_breakdown_combined). Cache the raw bytes of
        # the last connection table that was verified (via the real, full
        # ConnectionTable()+compare_to() path) to match this BLACS session's
        # active connection table. On a later submission, do a cheap raw-bytes
        # read and only take the fast path (skip the parse+compare) on an exact
        # byte-for-byte match -- any difference, or any error in the fast path,
        # unconditionally falls back to the full, safe check.
        self._connection_table_cache_enabled = _environment_flag(
            'BLACS_CONNECTION_TABLE_CACHE', default=True
        )
        self._verified_connection_table_raw = None
        # CODEX CHANGE END: diag_submission_breakdown

        # CODEX CHANGE START: diag_submission_breakdown -- GUI throttle during pending
        # Experiment: the ~20ms/shot "queueing wait" (main thread busy before
        # picking up a submission's process()) was measured while the test
        # harness's bulk-preload pause keeps GUI updates explicitly ENABLED
        # (see manage()'s paused branch) -- i.e. the queue treeview repaints on
        # every process_request()'s append() the whole time shots are being
        # bulk-submitted, same mechanism as the OutputBox finding earlier. This
        # flag lets a diagnostic hook (test_support/sitecustomize.py's preload
        # hook) keep GUI updates suppressed through that pause instead, to
        # measure whether it reduces the queueing wait. Off by default --
        # normal/manual pausing must keep the UI live.
        self._suppress_gui_during_preload = _environment_flag(
            'BLACS_THROTTLE_DURING_PRELOAD', default=False
        )
        # CODEX CHANGE END: diag_submission_breakdown
        
        self._logger = logging.getLogger('BLACS.QueueManager')

        # CODEX CHANGE START: track whether Qt repainting is currently
        # suppressed on the main window (see _set_gui_updates_enabled), and
        # allow a bounded-rate "pulse" of live repaints during an otherwise
        # suppressed run (see _maybe_pulse_gui_refresh) instead of freezing
        # the UI completely for the whole run.
        self._gui_updates_disabled = False
        self._gui_refresh_interval = float(os.environ.get('BLACS_GUI_REFRESH_INTERVAL_S', '0.5') or 0.5)
        self._last_gui_refresh_time = 0.0
        # CODEX CHANGE END

        # Create listview model
        self._model = QStandardItemModel()
        self._create_headers()
        self._ui.treeview.setModel(self._model)
        self._ui.treeview.add_to_queue = self.process_request
        self._ui.treeview.delete_selection = self._delete_selected_items
        
        # set up buttons
        self._ui.queue_pause_button.toggled.connect(self._toggle_pause)
        self._ui.queue_repeat_button.toggled.connect(self._toggle_repeat)
        self._ui.queue_delete_button.clicked.connect(self._delete_selected_items)
        self._ui.queue_clear_button.clicked.connect(self._toggle_clear)
        self._ui.actionAdd_to_queue.triggered.connect(self.on_add_shots_triggered)
        self._ui.queue_add_button.setDefaultAction(self._ui.actionAdd_to_queue)
        self._ui.queue_push_up.clicked.connect(self._move_up)
        self._ui.queue_push_down.clicked.connect(self._move_down)
        self._ui.queue_push_to_top.clicked.connect(self._move_top)
        self._ui.queue_push_to_bottom.clicked.connect(self._move_bottom)

        # Set the elision of the status labels:
        elide_label(self._ui.queue_status, self._ui.queue_status_verticalLayout, Qt.ElideRight)
        elide_label(self._ui.running_shot_name, self._ui.queue_status_verticalLayout, Qt.ElideLeft)
        
        # Set up repeat mode button menu:
        self.repeat_mode_menu = QMenu(self._ui)

        self.action_repeat_all = QAction(QIcon(self.ICON_REPEAT), 'Repeat all', self._ui)
        self.action_repeat_last = QAction(QIcon(self.ICON_REPEAT_LAST), 'Repeat last', self._ui)

        self.action_repeat_all.triggered.connect(lambda *args: setattr(self, 'manager_repeat_mode', self.REPEAT_ALL))
        self.action_repeat_last.triggered.connect(lambda *args: setattr(self, 'manager_repeat_mode', self.REPEAT_LAST))

        self.repeat_mode_menu.addAction(self.action_repeat_all)
        self.repeat_mode_menu.addAction(self.action_repeat_last)

        self._ui.repeat_mode_select_button.setMenu(self.repeat_mode_menu)

        # The button already has an arrow indicating a menu, don't draw another one:
        self._ui.repeat_mode_select_button.setStyleSheet("QToolButton::menu-indicator{width: 0;}")

        self.manager = threading.Thread(target = self.manage)
        self.manager.daemon=True
        self.manager.start()

    def _create_headers(self):
        self._model.setHorizontalHeaderItem(FILEPATH_COLUMN, QStandardItem('Filepath'))
        
    def get_save_data(self):
        # get list of files in the queue
        file_list = []
        for i in range(self._model.rowCount()):
            file_list.append(self._model.item(i).text())
        # get button states
        return {'manager_paused':self.manager_paused,
                'manager_repeat':self.manager_repeat,
                'manager_repeat_mode':self.manager_repeat_mode,
                'files_queued':file_list,
                'last_opened_shots_folder': self.last_opened_shots_folder
               }
    
    def restore_save_data(self,data):
        if 'manager_paused' in data:
            self.manager_paused = data['manager_paused']
        if 'manager_repeat' in data:
            self.manager_repeat = data['manager_repeat']
        if 'manager_repeat_mode' in data:
            self.manager_repeat_mode = data['manager_repeat_mode']
        if 'files_queued' in data:
            file_list = list(data['files_queued'])
            self._model.clear()
            self._create_headers()
            for file in file_list:
                self.process_request(str(file))
        if 'last_opened_shots_folder' in data:
            self.last_opened_shots_folder = data['last_opened_shots_folder']
        
    @property
    @inmain_decorator(True)
    def manager_running(self):
        return self._manager_running
        
    @manager_running.setter
    @inmain_decorator(True)
    def manager_running(self,value):
        value = bool(value)
        self._manager_running = value
        
    def _toggle_pause(self,checked):    
        self.manager_paused = checked

    def _toggle_clear(self):
        self._model.clear()
        self._create_headers()
        # CODEX CHANGE START: performance_hack branch
        self._performance_shot_metadata.clear()
        self._performance_front_panel_data = None
        self._performance_reuse_front_panel = False
        # CODEX CHANGE END: performance_hack branch

    @property
    @inmain_decorator(True)
    def manager_paused(self):
        return self._manager_paused
    
    @manager_paused.setter
    @inmain_decorator(True)
    def manager_paused(self,value):
        value = bool(value)
        self._manager_paused = value
        if value != self._ui.queue_pause_button.isChecked():
            self._ui.queue_pause_button.setChecked(value)
    
    def _toggle_repeat(self,checked):    
        self.manager_repeat = checked
        
    @property
    @inmain_decorator(True)
    def manager_repeat(self):
        return self._manager_repeat

    @manager_repeat.setter
    @inmain_decorator(True)
    def manager_repeat(self,value):
        value = bool(value)
        self._manager_repeat = value
        if value != self._ui.queue_repeat_button.isChecked():
            self._ui.queue_repeat_button.setChecked(value)

    @property
    @inmain_decorator(True)
    def manager_repeat_mode(self):
        return self._manager_repeat_mode

    @manager_repeat_mode.setter
    @inmain_decorator(True)
    def manager_repeat_mode(self, value):
        assert value in [self.REPEAT_LAST, self.REPEAT_ALL]
        self._manager_repeat_mode = value
        button = self._ui.queue_repeat_button
        if value == self.REPEAT_ALL:
            button.setIcon(QIcon(self.ICON_REPEAT))
        elif value == self.REPEAT_LAST:
            button.setIcon(QIcon(self.ICON_REPEAT_LAST))

    def on_add_shots_triggered(self):
        shot_files = QFileDialog.getOpenFileNames(self._ui, 'Select shot files',
                                                  self.last_opened_shots_folder,
                                                  "HDF5 files (*.h5)")
        if isinstance(shot_files, tuple):
            shot_files, _ = shot_files

        if not shot_files:
            # User cancelled selection
            return
        # Convert to standard platform specific path, otherwise Qt likes forward slashes:
        shot_files = [os.path.abspath(str(shot_file)) for shot_file in shot_files]

        # Save the containing folder for use next time we open the dialog box:
        self.last_opened_shots_folder = os.path.dirname(shot_files[0])
        # Queue the files to be opened:
        for filepath in shot_files:
            if filepath.endswith('.h5'):
                self.process_request(str(filepath))

    def _delete_selected_items(self):
        index_list = self._ui.treeview.selectedIndexes()
        while index_list:
            self._model.takeRow(index_list[0].row())
            index_list = self._ui.treeview.selectedIndexes()
    
    def _move_up(self):        
        # Get the selection model from the treeview
        selection_model = self._ui.treeview.selectionModel()    
        # Create a list of select row indices
        selected_row_list = [index.row() for index in sorted(selection_model.selectedRows())]
        # For each row selected
        for i,row in enumerate(selected_row_list):
            # only move the row if it is not element 0, and the row above it is not selected
            # (note that while a row above may have been initially selected, it should by now, be one row higher
            # since we start moving elements of the list upwards starting from the lowest index)
            if row > 0 and (row-1) not in selected_row_list:
                # Remove the selected row
                items = self._model.takeRow(row)
                # Add the selected row into a position one above
                self._model.insertRow(row-1,items)
                # Since it is now a newly inserted row, select it again
                selection_model.select(self._model.indexFromItem(items[0]),QItemSelectionModel.SelectCurrent)
                # reupdate the list of selected indices to reflect this change
                selected_row_list[i] -= 1
       
    def _move_down(self):
        # Get the selection model from the treeview
        selection_model = self._ui.treeview.selectionModel()    
        # Create a list of select row indices
        selected_row_list = [index.row() for index in reversed(sorted(selection_model.selectedRows()))]
        # For each row selected
        for i,row in enumerate(selected_row_list):
            # only move the row if it is not the last element, and the row above it is not selected
            # (note that while a row below may have been initially selected, it should by now, be one row lower
            # since we start moving elements of the list upwards starting from the highest index)
            if row < self._model.rowCount()-1 and (row+1) not in selected_row_list:
                # Remove the selected row
                items = self._model.takeRow(row)
                # Add the selected row into a position one above
                self._model.insertRow(row+1,items)
                # Since it is now a newly inserted row, select it again
                selection_model.select(self._model.indexFromItem(items[0]),QItemSelectionModel.SelectCurrent)
                # reupdate the list of selected indices to reflect this change
                selected_row_list[i] += 1
        
    def _move_top(self):
        # Get the selection model from the treeview
        selection_model = self._ui.treeview.selectionModel()    
        # Create a list of select row indices
        selected_row_list = [index.row() for index in sorted(selection_model.selectedRows())]
        # For each row selected
        for i,row in enumerate(selected_row_list):
            # only move the row while it is not element 0, and the row above it is not selected
            # (note that while a row above may have been initially selected, it should by now, be one row higher
            # since we start moving elements of the list upwards starting from the lowest index)
            while row > 0 and (row-1) not in selected_row_list:
                # Remove the selected row
                items = self._model.takeRow(row)
                # Add the selected row into a position one above
                self._model.insertRow(row-1,items)
                # Since it is now a newly inserted row, select it again
                selection_model.select(self._model.indexFromItem(items[0]),QItemSelectionModel.SelectCurrent)
                # reupdate the list of selected indices to reflect this change
                selected_row_list[i] -= 1
                row -= 1
              
    def _move_bottom(self):
        selection_model = self._ui.treeview.selectionModel()    
        # Create a list of select row indices
        selected_row_list = [index.row() for index in reversed(sorted(selection_model.selectedRows()))]
        # For each row selected
        for i,row in enumerate(selected_row_list):
            # only move the row while it is not the last element, and the row above it is not selected
            # (note that while a row below may have been initially selected, it should by now, be one row lower
            # since we start moving elements of the list upwards starting from the highest index)
            while row < self._model.rowCount()-1 and (row+1) not in selected_row_list:
                # Remove the selected row
                items = self._model.takeRow(row)
                # Add the selected row into a position one above
                self._model.insertRow(row+1,items)
                # Since it is now a newly inserted row, select it again
                selection_model.select(self._model.indexFromItem(items[0]),QItemSelectionModel.SelectCurrent)
                # reupdate the list of selected indices to reflect this change
                selected_row_list[i] += 1
                row += 1
    
    @inmain_decorator(True)
    def append(self, h5files):
        for file in h5files:
            item = QStandardItem(file)
            item.setToolTip(file)
            self._model.appendRow(item)
    
    @inmain_decorator(True)
    def prepend(self,h5file):
        if not self.is_in_queue(h5file):
            self._model.insertRow(0,QStandardItem(h5file))
    
    # CODEX CHANGE START: diag_submission_breakdown -- connection table cache
    def _read_raw_connection_table(self, h5_filepath):
        """Cheaply read just the data the full ConnectionTable parse and
        compare_to() are a pure function of, without building any Connection
        objects. Used only to decide whether the expensive full check can be
        skipped; the full check itself is unchanged and is always what
        actually gets asked "does this match?" on a cache miss."""
        # CODEX CHANGE START: diag_submission_breakdown -- split open from read
        log_event(self._logger, 'queue_fastpath_h5_open_start', h5_filepath)
        # CODEX CHANGE END: diag_submission_breakdown
        with h5py.File(h5_filepath, 'r') as hdf5_file:
            # CODEX CHANGE START: diag_submission_breakdown -- split open from read
            log_event(self._logger, 'queue_fastpath_h5_open_end', h5_filepath)
            # CODEX CHANGE END: diag_submission_breakdown
            dataset = hdf5_file['connection table']
            # NOTE: this dataset has an object-typed (vlen string) field, so
            # .tobytes() would serialise Python object pointers, not string
            # content -- two logically-identical tables would then almost
            # never compare equal. Keep the actual structured array and
            # compare it with np.array_equal (content-based) instead.
            raw_table = dataset[:]
            # CODEX CHANGE START: diag_submission_breakdown -- split open from read
            log_event(self._logger, 'queue_fastpath_dataset_read_end', h5_filepath)
            # CODEX CHANGE END: diag_submission_breakdown
            try:
                master_pseudoclock = _ensure_str(dataset.attrs['master_pseudoclock'])
            except KeyError:
                master_pseudoclock = None
        return (raw_table, master_pseudoclock)

    def _raw_connection_tables_equal(self, a, b):
        """Content-based equality for the (raw_table, master_pseudoclock)
        tuples returned by _read_raw_connection_table."""
        if a is None or b is None:
            return False
        raw_a, pseudo_a = a
        raw_b, pseudo_b = b
        if pseudo_a != pseudo_b:
            return False
        if raw_a.shape != raw_b.shape or raw_a.dtype != raw_b.dtype:
            return False
        return bool(np.array_equal(raw_a, raw_b))

    def process_request(self,h5_filepath):
        # CODEX CHANGE START: performance cache A/B diagnostics
        log_event(
            self._logger,
            'queue_process_request_start',
            h5_filepath,
            cache_enabled=self._performance_cache_enabled,
        )
        if (
            self._diagnostic_preload_count
            and self._diagnostic_preload_received == 0
        ):
            self.manager_paused = True
            log_event(
                self._logger,
                'queue_diagnostic_preload_paused',
                h5_filepath,
                preload_count=self._diagnostic_preload_count,
            )
        log_event(
            self._logger,
            'queue_connection_table_check_start',
            h5_filepath,
        )
        # CODEX CHANGE END: performance cache A/B diagnostics
        # check connection table
        # CODEX CHANGE START: diag_submission_breakdown -- connection table cache
        # Fast path: every file in one compiled batch shares the same hardware
        # wiring, so if this file's raw connection-table bytes are identical to
        # the last file we fully verified (parsed + compare_to'd) against this
        # session's active connection table, the result MUST be the same
        # "match" -- compare_to() and the parse are both pure functions of
        # these bytes plus the (fixed, session-lifetime) active table. Any
        # difference, or any error reading the fast-path bytes, unconditionally
        # falls through to the full, original check below -- this can only
        # ever make the check take the slow path more than truly necessary,
        # never skip a check that would have caught a real mismatch.
        fast_path_hit = False
        result, error = None, {}
        if self._connection_table_cache_enabled and self._verified_connection_table_raw is not None:
            try:
                raw_now = self._read_raw_connection_table(h5_filepath)
            except Exception:
                raw_now = None
            if self._raw_connection_tables_equal(raw_now, self._verified_connection_table_raw):
                result, error = True, {}
                fast_path_hit = True
        log_event(
            self._logger,
            'queue_connection_table_fast_path',
            h5_filepath,
            hit=fast_path_hit,
        )
        # CODEX CHANGE END: diag_submission_breakdown
        if not fast_path_hit:
            try:
                new_conn = ConnectionTable(h5_filepath, logging_prefix='BLACS')
            except Exception:
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(
                    self._logger,
                    'queue_connection_table_check_end',
                    h5_filepath,
                    outcome='error',
                )
                # CODEX CHANGE END: performance cache A/B diagnostics
                return "H5 file not accessible to Control PC\n"
            # CODEX CHANGE START: diag_submission_breakdown -- split parse from compare
            log_event(self._logger, 'queue_connection_table_parsed', h5_filepath)
            # CODEX CHANGE END: diag_submission_breakdown
            result,error = inmain(self.BLACS.connection_table.compare_to,new_conn)
            # CODEX CHANGE START: diag_submission_breakdown -- connection table cache
            if result and self._connection_table_cache_enabled:
                try:
                    self._verified_connection_table_raw = self._read_raw_connection_table(h5_filepath)
                except Exception:
                    self._verified_connection_table_raw = None
            # CODEX CHANGE END: diag_submission_breakdown
        # CODEX CHANGE START: performance cache A/B diagnostics
        log_event(
            self._logger,
            'queue_connection_table_check_end',
            h5_filepath,
            outcome='match' if result else 'mismatch',
            fast_path=fast_path_hit,
        )
        # CODEX CHANGE END: performance cache A/B diagnostics
        if result:
            # Has this run file been run already?
            # CODEX CHANGE START: performance cache A/B diagnostics
            log_event(self._logger, 'queue_rerun_check_start', h5_filepath)
            # CODEX CHANGE END: performance cache A/B diagnostics
            with h5py.File(h5_filepath, 'r') as h5_file:
                if 'data' in h5_file['/']:
                    rerun = True
                else:
                    rerun = False
            # CODEX CHANGE START: performance cache A/B diagnostics
            log_event(
                self._logger,
                'queue_rerun_check_end',
                h5_filepath,
                rerun=rerun,
            )
            # CODEX CHANGE END: performance cache A/B diagnostics
            if rerun or self.is_in_queue(h5_filepath):
                self._logger.debug('Run file has already been run! Creating a fresh copy to rerun')
                new_h5_filepath, repeat_number = self.new_rep_name(h5_filepath)
                # Keep counting up until we get a filename that isn't in the filesystem:
                while os.path.exists(new_h5_filepath):
                    new_h5_filepath, repeat_number = self.new_rep_name(new_h5_filepath)
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(
                    self._logger,
                    'queue_clean_h5_start',
                    new_h5_filepath,
                    source_file=h5_filepath,
                )
                # CODEX CHANGE END: performance cache A/B diagnostics
                success = self.clean_h5_file(h5_filepath, new_h5_filepath, repeat_number=repeat_number)
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(
                    self._logger,
                    'queue_clean_h5_end',
                    new_h5_filepath,
                    source_file=h5_filepath,
                    success=success,
                )
                # CODEX CHANGE END: performance cache A/B diagnostics
                if not success:
                   return 'Cannot create a re run of this experiment. Is it a valid run file?'
                # CODEX CHANGE START: performance_hack branch
                self._cache_performance_shot_metadata(new_h5_filepath)
                # CODEX CHANGE END: performance_hack branch
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_append_start', new_h5_filepath)
                # CODEX CHANGE END: performance cache A/B diagnostics
                self.append([new_h5_filepath])
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_append_end', new_h5_filepath)
                # CODEX CHANGE END: performance cache A/B diagnostics
                message = "Experiment added successfully: experiment to be re-run\n"
                queued_path = new_h5_filepath
            else:
                # CODEX CHANGE START: performance_hack branch
                self._cache_performance_shot_metadata(h5_filepath)
                # CODEX CHANGE END: performance_hack branch
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_append_start', h5_filepath)
                # CODEX CHANGE END: performance cache A/B diagnostics
                self.append([h5_filepath])
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_append_end', h5_filepath)
                # CODEX CHANGE END: performance cache A/B diagnostics
                message = "Experiment added successfully\n"
                queued_path = h5_filepath
            # CODEX CHANGE START: performance cache A/B diagnostics
            if self._diagnostic_preload_count:
                self._diagnostic_preload_received += 1
                if (
                    self._diagnostic_preload_received
                    >= self._diagnostic_preload_count
                ):
                    log_event(
                        self._logger,
                        'queue_diagnostic_preload_released',
                        queued_path,
                        preload_count=self._diagnostic_preload_count,
                    )
                    self.manager_paused = False
            log_event(
                self._logger,
                'queue_process_request_end',
                queued_path,
                cache_enabled=self._performance_cache_enabled,
                outcome='queued',
            )
            # CODEX CHANGE END: performance cache A/B diagnostics
            if self.manager_paused:
                message += "Warning: Queue is currently paused\n"
            if not self.manager_running:
                message = "Error: Queue is not running\n"
            return message
        else:
            # TODO: Parse and display the contents of "error" in a more human readable format for analysis of what is wrong!
            message =  ("Connection table of your file is not a subset of the experimental control apparatus.\n"
                       "You may have:\n"
                       "    Submitted your file to the wrong control PC\n"
                       "    Added new channels to your h5 file, without rewiring the experiment and updating the control PC\n"
                       "    Renamed a channel at the top of your script\n"
                       "    Submitted an old file, and the experiment has since been rewired\n"
                       "\n"
                       "Please verify your experiment script matches the current experiment configuration, and try again\n"
                       "The error was %s\n"%error)
            return message

    # CODEX CHANGE START: performance_hack branch
    def _shot_file_signature(self, h5_filepath):
        """Return a cheap signature used to reject a stale metadata cache."""
        stat_result = os.stat(h5_filepath)
        return stat_result.st_mtime_ns, stat_result.st_size

    def _read_shot_device_metadata(self, h5_filepath, phase='lookup'):
        """Read the normal BLACS device metadata from one compiled shot file."""
        # CODEX CHANGE START: performance cache A/B diagnostics
        log_event(
            self._logger,
            'queue_metadata_h5_read_start',
            h5_filepath,
            phase=phase,
            cache_enabled=self._performance_cache_enabled,
        )
        # CODEX CHANGE END: performance cache A/B diagnostics
        devices_in_use = {}
        start_order = {}
        stop_order = {}
        with h5py.File(h5_filepath, 'r') as hdf5_file:
            for name in hdf5_file['devices']:
                device_properties = labscript_utils.properties.get(
                    hdf5_file, name, 'device_properties'
                )
                devices_in_use[name] = self.BLACS.tablist[name]
                start_order[name] = device_properties.get('start_order', None)
                stop_order[name] = device_properties.get('stop_order', None)
        # CODEX CHANGE START: performance cache A/B diagnostics
        log_event(
            self._logger,
            'queue_metadata_h5_read_end',
            h5_filepath,
            phase=phase,
            cache_enabled=self._performance_cache_enabled,
            device_count=len(devices_in_use),
        )
        # CODEX CHANGE END: performance cache A/B diagnostics
        return devices_in_use, start_order, stop_order

    def _cache_performance_shot_metadata(self, h5_filepath):
        """Cache only the known two-device sequence used on this control PC."""
        # CODEX CHANGE START: performance cache A/B diagnostics
        log_event(
            self._logger,
            'queue_metadata_preload_start',
            h5_filepath,
            cache_enabled=self._performance_cache_enabled,
        )
        if not self._performance_cache_enabled:
            log_event(
                self._logger,
                'queue_metadata_preload_end',
                h5_filepath,
                cache_enabled=False,
                outcome='disabled',
            )
            return
        # CODEX CHANGE END: performance cache A/B diagnostics
        try:
            metadata = self._read_shot_device_metadata(h5_filepath, phase='preload')
            device_names = frozenset(metadata[0])
            if device_names != PERFORMANCE_HACK_DEVICE_NAMES:
                self._performance_shot_metadata.pop(h5_filepath, None)
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(
                    self._logger,
                    'queue_metadata_preload_end',
                    h5_filepath,
                    cache_enabled=True,
                    outcome='device_mismatch',
                )
                # CODEX CHANGE END: performance cache A/B diagnostics
                return
            self._performance_shot_metadata[h5_filepath] = (
                self._shot_file_signature(h5_filepath), metadata
            )
            # CODEX CHANGE START: performance cache A/B diagnostics
            log_event(
                self._logger,
                'queue_metadata_preload_end',
                h5_filepath,
                cache_enabled=True,
                outcome='cached',
            )
            # CODEX CHANGE END: performance cache A/B diagnostics
        except Exception:
            # A cache miss is safe. The queue manager will use the normal path.
            self._performance_shot_metadata.pop(h5_filepath, None)
            self._logger.warning(
                'Could not cache BLACS metadata for %s; using the normal path.',
                h5_filepath,
                exc_info=True,
            )
            # CODEX CHANGE START: performance cache A/B diagnostics
            log_event(
                self._logger,
                'queue_metadata_preload_end',
                h5_filepath,
                cache_enabled=True,
                outcome='error',
            )
            # CODEX CHANGE END: performance cache A/B diagnostics

    def get_shot_device_metadata(self, h5_filepath):
        """Return metadata and whether the local performance path is eligible."""
        # CODEX CHANGE START: performance cache A/B diagnostics
        log_event(
            self._logger,
            'queue_metadata_lookup_start',
            h5_filepath,
            cache_enabled=self._performance_cache_enabled,
        )
        if not self._performance_cache_enabled:
            metadata = self._read_shot_device_metadata(h5_filepath, phase='lookup')
            is_eligible = frozenset(metadata[0]) == PERFORMANCE_HACK_DEVICE_NAMES
            log_event(
                self._logger,
                'queue_metadata_lookup_end',
                h5_filepath,
                cache_enabled=False,
                outcome='disabled_read',
                performance_eligible=is_eligible,
            )
            return (*metadata, is_eligible)
        miss_reason = 'not_preloaded'
        # CODEX CHANGE END: performance cache A/B diagnostics
        cached = self._performance_shot_metadata.get(h5_filepath)
        if cached is not None:
            cached_signature, metadata = cached
            try:
                if self._shot_file_signature(h5_filepath) == cached_signature:
                    # CODEX CHANGE START: performance cache A/B diagnostics
                    log_event(
                        self._logger,
                        'queue_metadata_lookup_end',
                        h5_filepath,
                        cache_enabled=True,
                        outcome='hit',
                        performance_eligible=True,
                    )
                    # CODEX CHANGE END: performance cache A/B diagnostics
                    return (*metadata, True)
                # CODEX CHANGE START: performance cache A/B diagnostics
                miss_reason = 'signature_changed'
                # CODEX CHANGE END: performance cache A/B diagnostics
            except OSError:
                # CODEX CHANGE START: performance cache A/B diagnostics
                miss_reason = 'stat_error'
                # CODEX CHANGE END: performance cache A/B diagnostics

        metadata = self._read_shot_device_metadata(h5_filepath, phase='lookup')
        is_eligible = frozenset(metadata[0]) == PERFORMANCE_HACK_DEVICE_NAMES
        if is_eligible:
            try:
                self._performance_shot_metadata[h5_filepath] = (
                    self._shot_file_signature(h5_filepath), metadata
                )
            except OSError:
                pass
        # CODEX CHANGE START: performance cache A/B diagnostics
        log_event(
            self._logger,
            'queue_metadata_lookup_end',
            h5_filepath,
            cache_enabled=True,
            outcome='miss_' + miss_reason,
            performance_eligible=is_eligible,
        )
        # CODEX CHANGE END: performance cache A/B diagnostics
        return (*metadata, is_eligible)
    # CODEX CHANGE END: performance_hack branch
            
    def new_rep_name(self, h5_filepath):
        basename, ext = os.path.splitext(h5_filepath)
        if '_rep' in basename and ext == '.h5':
            reps = basename.split('_rep')[-1]
            try:
                reps = int(reps)
            except ValueError:
                # not a rep
                pass
            else:
                return ''.join(basename.split('_rep')[:-1]) + '_rep%05d.h5' % (reps + 1), reps + 1
        return basename + '_rep%05d.h5' % 1, 1
        
    def clean_h5_file(self, h5file, new_h5_file, repeat_number=0):
        try:
            with h5py.File(h5file, 'r') as old_file:
                with h5py.File(new_h5_file, 'w') as new_file:
                    groups_to_copy = [
                        'devices',
                        'calibrations',
                        'script',
                        'globals',
                        'connection table',
                        'labscriptlib',
                        'waits',
                        'time_markers',
                        'shot_properties',
                    ]
                    for group in groups_to_copy:
                        if group in old_file:
                            new_file.copy(old_file[group], group)
                    for name in old_file.attrs:
                        new_file.attrs[name] = old_file.attrs[name]
                    new_file.attrs['run repeat'] = repeat_number
        except Exception:
            # raise
            self._logger.exception('Clean H5 File Error.')
            return False
            
        return True
    
    @inmain_decorator(wait_for_return=True)    
    def is_in_queue(self,path):                
        item = self._model.findItems(path,column=FILEPATH_COLUMN)
        if item:
            return True
        else:
            return False

    # TODO: Need to make a decision to remove entirely as the GUI updates dont give much 
    # useful information
    # @inmain_decorator(wait_for_return=True)
    def set_status(self, queue_status, shot_filepath=None):
        pass
        # self._ui.queue_status.setText(str(queue_status))
        # if shot_filepath is not None:
        #     self._ui.running_shot_name.setText('<b>%s</b>'% str(os.path.basename(shot_filepath)))
        # else:
        #     self._ui.running_shot_name.setText('')
        
    @inmain_decorator(wait_for_return=True)
    def get_status(self):
        return self._ui.queue_status.text()
            
    @inmain_decorator(wait_for_return=True)
    def get_next_file(self):
        return str(self._model.takeRow(0)[0].text())
    
    @inmain_decorator(wait_for_return=True)
    def has_next_file(self):
        return self._model.rowCount() > 0
      
    def transition_device_to_buffered(self, name, transition_list, h5file, restart_receiver):
        tab = self.BLACS.tablist[name]
        if self.get_device_error_state(name,self.BLACS.tablist):
            return False
        tab.connect_restart_receiver(restart_receiver)
        tab.transition_to_buffered(h5file,self.current_queue)
        transition_list[name] = tab
        return True
    
    @inmain_decorator(wait_for_return=True)
    def get_device_error_state(self,name,device_list):
        return device_list[name].error_message
       
     
    def _set_gui_updates_enabled(self, enabled):
        """Suppress or restore Qt repainting of the main window.

        Disabling repaint while shots are running back-to-back removes a
        large, real GUI-thread cost (front-panel/status-icon repainting
        competes with the Tab state-machine for the same Qt event loop);
        re-enabling on pause/idle keeps the UI live and responsive whenever
        the queue isn't actively burning through shots.
        """
        # CODEX CHANGE START: production version of the setUpdatesEnabled
        # experiment -- toggles instead of permanently disabling, so the UI
        # stays usable.
        if enabled == (not self._gui_updates_disabled):
            return
        from blacs.codex_timing import log_event

        inmain(self._ui.setUpdatesEnabled, enabled)
        self._gui_updates_disabled = not enabled
        log_event(self._logger, 'gui_updates_enabled' if enabled else 'gui_updates_disabled')
        # CODEX CHANGE END

    def _maybe_pulse_gui_refresh(self):
        """Allow one bounded-rate live repaint even while otherwise suppressed.

        Keeps a visible refresh rate (default every BLACS_GUI_REFRESH_INTERVAL_S
        seconds, 0.5 s) during a continuous run instead of fully freezing the
        UI, while still skipping the large majority of individual per-shot
        repaints that make the fully-suppressed mode fast.
        """
        # CODEX CHANGE START: bounded-rate refresh pulse.
        if not self._gui_updates_disabled:
            return
        now = time.time()
        if now - self._last_gui_refresh_time < self._gui_refresh_interval:
            return
        from blacs.codex_timing import log_event

        inmain(self._ui.setUpdatesEnabled, True)
        inmain(self._ui.repaint)
        inmain(self._ui.setUpdatesEnabled, False)
        self._last_gui_refresh_time = now
        log_event(self._logger, 'gui_refresh_pulse')
        # CODEX CHANGE END

    def manage(self):
        logger = logging.getLogger('BLACS.queue_manager.thread')
        process_tree.zlock_client.set_thread_name('queue_manager') 
        # While the program is running!
        logger.info('starting')
        
        # HDF5 prints lots of errors by default, for things that aren't
        # actually errors. These are silenced on a per thread basis,
        # and automatically silenced in the main thread when h5py is
        # imported. So we'll silence them in this thread too:
        h5py._errors.silence_errors()
        
        # This name stores the queue currently being used to
        # communicate with tabs, so that abort signals can be put
        # to it when those tabs never respond and are restarted by
        # the user.
        self.current_queue = queue.Queue()

        #TODO: put in general configuration
        timeout_limit = 300 #seconds
        self.set_status("Idle")
        
        while self.manager_running:
            # If the pause button is pushed in, sleep
            if self.manager_paused:
                # CODEX CHANGE START: re-enable GUI repainting while paused --
                # unless a diagnostic experiment is deliberately keeping it
                # suppressed through a test-harness bulk-preload pause (see
                # _suppress_gui_during_preload / BLACS_THROTTLE_DURING_PRELOAD).
                # A real user pausing the queue should still see a live UI.
                if not self._suppress_gui_during_preload:
                    self._set_gui_updates_enabled(True)
                # CODEX CHANGE END
                # If there are experiments still in the queue, BLACs tabs will not have transition_to_manual
                # upon toggling the pause button
                # Transition all the devices still in MODE_POST_EXP to manual mode so the user can regain control
                transition_list = {}
                notify_queue = queue.Queue()
                for devicename, tab in self.BLACS.tablist.items():
                    if tab.mode == MODE_POST_EXP or tab.mode == MODE_TRANSITION_TO_POST_EXP:
                        self._logger.info(f"transitioning {devicename} to manual upon pause")
                        tab.transition_to_manual(notify_queue)
                        transition_list[devicename] = tab
                # Wait for their responses:
                while transition_list:
                    self._logger.info('Waiting for the following devices to finish transitioning to manual mode: %s'%str(transition_list))
                    try:
                        name, result = notify_queue.get(2)
                        if name == 'Queue Manager' and result == 'abort':
                            # Ignore any abort signals left in the queue, it is too
                            # late to abort in any case:
                            continue
                    except queue.Empty:
                        # 2 seconds without a device transitioning to manual mode.
                        # Is there an error:
                        for name in transition_list.copy():
                            if self.get_device_error_state(name, transition_list):
                                error_condition = True
                                self._logger.debug('%s is in an error state' % name)
                                del transition_list[name]
                        continue
                    if result == 'fail':
                        error_condition = True
                        self._logger.debug('%s failed to transition to manual' % name)
                    elif result == 'restart':
                        error_condition = True
                        self._logger.debug('%s restarted during transition to manual' % name)
                    elif self.get_device_error_state(name, self.BLACS.tablist):
                        error_condition = True
                        self._logger.debug('%s is in an error state' % name)
                    else:
                        self._logger.debug('%s finished transitioning to manual mode' % name)
                    del transition_list[name]

                if self.get_status() == "Idle":
                    logger.info('Paused')
                    self.set_status("Queue paused") 
                time.sleep(0.5)
                continue
            
            # Get the top file
            try:
                path = self.get_next_file()
                self.set_status('Preparing shot...', path)
                logger.info('Got a file: %s'%path)
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(
                    self._logger,
                    'queue_shot_iteration_start',
                    path,
                    cache_enabled=self._performance_cache_enabled,
                )
                # CODEX CHANGE END: performance cache A/B diagnostics
                # CODEX CHANGE START: disable GUI repainting while actively
                # burning through queued shots.
                self._set_gui_updates_enabled(False)
                # CODEX CHANGE END
            except Exception:
                # If no files, sleep for 1s,
                # CODEX CHANGE START: re-enable GUI repainting -- genuinely idle.
                self._set_gui_updates_enabled(True)
                # CODEX CHANGE END
                self.set_status("Idle")
                time.sleep(1)
                continue
            
            devices_in_use = {}
            transition_list = {}   
            self.current_queue = queue.Queue()
            # CODEX CHANGE START: performance_hack branch
            # This value is set only after a successful eligible shot. Clear it
            # now so every abort, pause, or error returns to normal behaviour.
            reuse_front_panel = self._performance_reuse_front_panel
            self._performance_reuse_front_panel = False
            # CODEX CHANGE END: performance_hack branch

            # Function to be run when abort button is clicked
            def abort_function():
                try:
                    # Set device name to "Queue Manager" which will never be a labscript device name
                    # as it is not a valid python variable name (has a space in it!)
                    self.current_queue.put(['Queue Manager', 'abort'])
                except Exception:
                    logger.exception('Could not send abort message to the queue manager')
        
            def restart_function(device_name):
                try:
                    self.current_queue.put([device_name, 'restart'])
                except Exception:
                    logger.exception('Could not send restart message to the queue manager for device %s'%device_name)
        
            ##########################################################################################################################################
            #                                                       transition to buffered                                                           #
            ########################################################################################################################################## 
            try:  
                # A Queue for event-based notification when the tabs have
                # completed transitioning to buffered:        
                
                timed_out = False
                error_condition = False
                abort = False
                restarted = False
                # self.set_status("Transitioning to buffered...", path)
                
                # Enable abort button, and link in current_queue:
                inmain(self._ui.queue_abort_button.clicked.connect,abort_function)
                inmain(self._ui.queue_abort_button.setEnabled,True)
                                
                ##########################################################################################################################################
                #                                                        Plugin callbacks                                                                #
                ########################################################################################################################################## 
                for callback in plugins.get_callbacks('pre_transition_to_buffered'):
                    try:
                        callback(path)
                    except Exception:
                        logger.exception("Plugin callback raised an exception")

                start_time = time.time()
                
                # CODEX CHANGE START: performance_hack branch
                # Use metadata captured when this exact HDF5 file entered the
                # queue. A modified file or any other device set reads HDF5 here.
                (
                    devices_in_use,
                    start_order,
                    stop_order,
                    performance_eligible,
                ) = self.get_shot_device_metadata(path)
                # CODEX CHANGE END: performance_hack branch

                # Sort the devices into groups based on their start_order and stop_order
                start_groups = defaultdict(set)
                stop_groups = defaultdict(set)
                for name in devices_in_use:
                    start_groups[start_order[name]].add(name)
                    stop_groups[stop_order[name]].add(name)

                while (transition_list or start_groups) and not error_condition:
                    if not transition_list:
                        # Ready to transition the next group:
                        for name in start_groups.pop(min(start_groups)):
                            try:
                                # Connect restart signal from tabs to current_queue and transition the device to buffered mode
                                success = self.transition_device_to_buffered(name,transition_list,path,restart_function)
                                if not success:
                                    logger.error('%s has an error condition, aborting run' % name)
                                    error_condition = True
                                    break
                            except Exception:
                                logger.exception('Exception while transitioning %s to buffered mode.'%(name))
                                error_condition = True
                                break
                        if error_condition:
                            break
                        
                    try:
                        # Wait for a device to transtition_to_buffered:
                        logger.debug('Waiting for the following devices to finish transitioning to buffered mode: %s'%str(transition_list))
                        device_name, result = self.current_queue.get(timeout=2)
                        
                        #Handle abort button signal
                        if device_name == 'Queue Manager' and result == 'abort':
                            # we should abort the run
                            logger.info('abort signal received from GUI')
                            abort = True
                            break
                            
                        if result == 'fail':
                            logger.info('abort signal received during transition to buffered of %s' % device_name)
                            error_condition = True
                            break
                        elif result == 'restart':
                            logger.info('Device %s was restarted, aborting shot.'%device_name)
                            restarted = True
                            break
                            
                        logger.debug('%s finished transitioning to buffered mode' % device_name)
                        
                        # The tab says it's done, but does it have an error condition?
                        if self.get_device_error_state(device_name,transition_list):
                            logger.error('%s has an error condition, aborting run' % device_name)
                            error_condition = True
                            break

                        del transition_list[device_name]
                    except queue.Empty:
                        # It's been 2 seconds without a device finishing
                        # transitioning to buffered. Is there an error?
                        for name in transition_list:
                            if self.get_device_error_state(name,transition_list):
                                error_condition = True
                                break
                                
                        if error_condition:
                            break
                            
                        # Has programming timed out?
                        if time.time() - start_time > timeout_limit:
                            logger.error('Transitioning to buffered mode timed out')
                            timed_out = True
                            break

                # Handle if we broke out of loop due to timeout or error:
                if timed_out or error_condition or abort or restarted:
                    # Pause the queue, re add the path to the top of the queue, and set a status message!
                    # only if we aren't responding to an abort click
                    if not abort:
                        self.manager_paused = True
                        self.prepend(path)                
                    if timed_out:
                        self.set_status("Programming timed out\nQueue paused")
                    elif abort:
                        self.set_status("Aborted")
                    elif restarted:
                        self.set_status("Device restarted in transition to\nbuffered. Aborted. Queue paused.")
                    else:
                        self.set_status("Device(s) in error state\nQueue Paused")
                        
                    # Abort the run for all devices in use:
                    # need to recreate the queue here because we don't want to hear from devices that are still transitioning to buffered mode
                    self.current_queue = queue.Queue()
                    for tab in devices_in_use.values():                        
                        # We call abort buffered here, because if each tab is either in mode=BUFFERED or transition_to_buffered failed in which case
                        # it should have called abort_transition_to_buffered itself and returned to manual mode
                        # Since abort buffered will only run in mode=BUFFERED, and the state is not queued indefinitely (aka it is deleted if we are not in mode=BUFFERED)
                        # this is the correct method call to make for either case
                        tab.abort_buffered(self.current_queue)
                        # We don't need to check the results of this function call because it will either be successful, or raise a visible error in the tab.
                        
                        # disconnect restart signal from tabs
                        inmain(tab.disconnect_restart_receiver,restart_function)
                        
                    # disconnect abort button and disable
                    inmain(self._ui.queue_abort_button.clicked.disconnect,abort_function)
                    inmain(self._ui.queue_abort_button.setEnabled,False)
                    
                    # Start a new iteration
                    continue
                
            
            
                ##########################################################################################################################################
                #                                                             SCIENCE!                                                                   #
                ##########################################################################################################################################
            
                # CODEX CHANGE START: performance_hack branch
                # Between eligible queued shots BLACS never returns control to
                # manual mode, so reuse the previous snapshot. It is still saved
                # into every HDF5 file below.
                # CODEX CHANGE START: performance cache A/B diagnostics
                front_panel_cache_hit = (
                    self._performance_cache_enabled
                    and performance_eligible
                    and reuse_front_panel
                    and self._performance_front_panel_data is not None
                )
                log_event(
                    self._logger,
                    'queue_front_panel_cache_decision',
                    path,
                    cache_enabled=self._performance_cache_enabled,
                    cache_hit=front_panel_cache_hit,
                    performance_eligible=performance_eligible,
                    reuse_requested=bool(reuse_front_panel),
                    snapshot_available=self._performance_front_panel_data is not None,
                )
                # CODEX CHANGE END: performance cache A/B diagnostics
                if front_panel_cache_hit:
                    states, tab_positions, window_data, plugin_data = self._performance_front_panel_data
                else:
                    # CODEX CHANGE START: performance cache A/B diagnostics
                    log_event(self._logger, 'queue_front_panel_get_start', path)
                    # CODEX CHANGE END: performance cache A/B diagnostics
                    states,tab_positions,window_data,plugin_data = self.BLACS.front_panel_settings.get_save_data()
                    # CODEX CHANGE START: performance cache A/B diagnostics
                    log_event(self._logger, 'queue_front_panel_get_end', path)
                    # CODEX CHANGE END: performance cache A/B diagnostics
                    if self._performance_cache_enabled and performance_eligible:
                        self._performance_front_panel_data = (
                            states, tab_positions, window_data, plugin_data
                        )
                # CODEX CHANGE END: performance_hack branch
                # self.set_status("Running (program time: %.3fs)..."%(time.time() - start_time), path)
                    
                # A Queue for event-based notification of when the experiment has finished.
                experiment_finished_queue = queue.Queue()
                logger.debug('About to start the master pseudoclock')
                run_time = datetime.datetime.now()

                ##########################################################################################################################################
                #                                                        Plugin callbacks                                                                #
                ########################################################################################################################################## 
                for callback in plugins.get_callbacks('science_starting'):
                    try:
                        callback(path)
                    except Exception:
                        logger.exception("Plugin callback raised an exception")

                #TODO: fix potential race condition if BLACS is closing when this line executes?
                self.BLACS.tablist[self.master_pseudoclock].start_run(experiment_finished_queue)
                
                                                
                # Wait for notification of the end of run:
                abort = False
                restarted = False
                done = False
                while not (abort or restarted or done):
                    try:
                        done = experiment_finished_queue.get(timeout=0.5) == 'done'
                    except queue.Empty:
                        pass
                    try:
                        # Poll self.current_queue for abort signal from button or device restart
                        device_name, result = self.current_queue.get_nowait()
                        if (device_name == 'Queue Manager' and result == 'abort'):
                            abort = True
                        if result == 'restart':
                            restarted = True
                        # Check for error states in tabs
                        for device_name, tab in devices_in_use.items():
                            if self.get_device_error_state(device_name,devices_in_use):
                                restarted = True
                    except queue.Empty:
                        pass
                        
                if abort or restarted:
                    for devicename, tab in devices_in_use.items():
                        if tab.mode == MODE_BUFFERED:
                            tab.abort_buffered(self.current_queue)
                        # disconnect restart signal from tabs 
                        inmain(tab.disconnect_restart_receiver,restart_function)
                                            
                # Disable abort button
                inmain(self._ui.queue_abort_button.clicked.disconnect,abort_function)
                inmain(self._ui.queue_abort_button.setEnabled,False)
                
                if restarted:                    
                    self.manager_paused = True
                    self.prepend(path)  
                    self.set_status("Device restarted during run.\nAborted. Queue paused")
                elif abort:
                    self.set_status("Aborted")
                    
                if abort or restarted:
                    # after disabling the abort button, we now start a new iteration
                    continue                
                
                logger.info('Run complete')
                # CODEX CHANGE START: bounded-rate GUI refresh, once per shot.
                self._maybe_pulse_gui_refresh()
                # CODEX CHANGE END
                # self.set_status("Saving data...", path)
            # End try/except block here
            except Exception:
                logger.exception("Error in queue manager execution. Queue paused.")

                # Raise the error in a thread for visibility
                zprocess.raise_exception_in_thread(sys.exc_info())
                # clean up the h5 file
                self.manager_paused = True
                # is this a repeat?
                with h5py.File(path, 'r') as h5_file:
                    repeat_number = h5_file.attrs.get('run repeat', 0)
                # clean the h5 file:
                temp_path = tempfilename()
                self.clean_h5_file(path, temp_path, repeat_number=repeat_number)
                try:
                    shutil.move(temp_path, path)
                except Exception:
                    msg = ('Couldn\'t delete failed run file %s, ' % path + 
                           'another process may be using it. Using alternate ' 
                           'filename for second attempt.')
                    logger.warning(msg, exc_info=True)
                    shutil.move(temp_path, path.replace('.h5','_retry.h5'))
                    path = path.replace('.h5','_retry.h5')
                # Put it back at the start of the queue:
                self.prepend(path)
                
                # Need to put devices back in manual mode
                self.current_queue = queue.Queue()
                for devicename, tab in devices_in_use.items():
                    if tab.mode == MODE_BUFFERED or tab.mode == MODE_TRANSITION_TO_BUFFERED:
                        tab.abort_buffered(self.current_queue)
                    # disconnect restart signal from tabs 
                    inmain(tab.disconnect_restart_receiver,restart_function)
                self.set_status("Error in queue manager\nQueue paused")

                # disconnect and disable abort button
                inmain(self._ui.queue_abort_button.clicked.disconnect,abort_function)
                inmain(self._ui.queue_abort_button.setEnabled,False)
                
                # Start a new iteration
                continue
                             
            ##########################################################################################################################################
            #                                                           SCIENCE OVER!                                                                #
            ##########################################################################################################################################
            finally:
                ##########################################################################################################################################
                #                                                        Plugin callbacks                                                                #
                ########################################################################################################################################## 
                for callback in plugins.get_callbacks('science_over'):
                    try:
                        callback(path)
                    except Exception:
                        logger.exception("Plugin callback raised an exception")

            
            ##########################################################################################################################################
            #                                                       Transition to manual                                                             #
            ##########################################################################################################################################
            # start new try/except block here                   
            try:
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_result_h5_start', path)
                # CODEX CHANGE END: performance cache A/B diagnostics
                with h5py.File(path,'r+') as hdf5_file:
                    # CODEX CHANGE START: performance cache A/B diagnostics
                    log_event(self._logger, 'queue_front_panel_store_start', path)
                    # CODEX CHANGE END: performance cache A/B diagnostics
                    self.BLACS.front_panel_settings.store_front_panel_in_h5(hdf5_file,states,tab_positions,window_data,plugin_data,save_conn_table=False, save_queue_data=False)
                    # CODEX CHANGE START: performance cache A/B diagnostics
                    log_event(self._logger, 'queue_front_panel_store_end', path)
                    # CODEX CHANGE END: performance cache A/B diagnostics

                    data_group = hdf5_file['/'].create_group('data')
                    # stamp with the run time of the experiment
                    hdf5_file.attrs['run time'] = run_time.strftime('%Y%m%dT%H%M%S.%f')
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_result_h5_end', path)
                # CODEX CHANGE END: performance cache A/B diagnostics

                # check if there is another file in the queue already
                queued_experiments = True
                try:
                    # CODEX CHANGE START: performance cache A/B diagnostics
                    log_event(self._logger, 'queue_has_next_start', path)
                    # CODEX CHANGE END: performance cache A/B diagnostics
                    queued_experiments = self.has_next_file()
                    # CODEX CHANGE START: performance cache A/B diagnostics
                    log_event(
                        self._logger,
                        'queue_has_next_end',
                        path,
                        has_next=queued_experiments,
                    )
                    # CODEX CHANGE END: performance cache A/B diagnostics
                except Exception:
                    pass

                error_condition = False
                response_list = {}
                # Keep executing post_experiment state of each tab and waiting on them until
                # they are all done or have all errored/restarted/failed. If one fails, we
                # still have to transition the rest to manual mode:
                # After the post_experiment state has been executed, implicitly transition to 
                # manual below if necessary 
                while stop_groups:
                    transition_list = {}
                    # Transition the next group to manual mode:
                    for name in stop_groups.pop(min(stop_groups)):
                        tab = devices_in_use[name]
                        try:
                            tab.post_experiment(self.current_queue, skip_manual=queued_experiments)
                            transition_list[name] = tab
                        except Exception:
                            logger.exception('Exception while transitioning %s to manual mode.'%(name))
                            error_condition = True
                    # Wait for their responses:
                    while transition_list:
                        logger.info('Waiting for the following devices to finish transitioning to manual mode: %s'%str(transition_list))
                        try:
                            name, result = self.current_queue.get(2)
                            if name == 'Queue Manager' and result == 'abort':
                                # Ignore any abort signals left in the queue, it is too
                                # late to abort in any case:
                                continue
                        except queue.Empty:
                            # 2 seconds without a device transitioning to manual mode.
                            # Is there an error:
                            for name in transition_list.copy():
                                if self.get_device_error_state(name, transition_list):
                                    error_condition = True
                                    logger.debug('%s is in an error state' % name)
                                    del transition_list[name]
                            continue
                        response_list[name] = result
                        if result == 'fail':
                            error_condition = True
                            logger.debug('%s failed to transition to manual' % name)
                        elif result == 'restart':
                            error_condition = True
                            logger.debug('%s restarted during transition to manual' % name)
                        elif self.get_device_error_state(name, devices_in_use):
                            error_condition = True
                            logger.debug('%s is in an error state' % name)
                        else:
                            logger.debug('%s finished transitioning to manual mode' % name)
                        # Once device has transitioned_to_manual, disconnect restart
                        # signal:
                        tab = devices_in_use[name]
                        inmain(tab.disconnect_restart_receiver, restart_function)
                        del transition_list[name]
                    
                if error_condition:                
                    self.set_status("Error in transtion to manual\nQueue Paused")
                                       
            except Exception:
                error_condition = True
                logger.exception("Error in queue manager execution. Queue paused.")
                self.set_status("Error in queue manager\nQueue paused")

                # Raise the error in a thread for visibility
                zprocess.raise_exception_in_thread(sys.exc_info())
                
            if error_condition:                
                # CODEX CHANGE START: performance_hack branch
                self._performance_front_panel_data = None
                self._performance_reuse_front_panel = False
                # CODEX CHANGE END: performance_hack branch
                # clean up the h5 file
                self.manager_paused = True
                # is this a repeat?
                with h5py.File(path, 'r') as h5_file:
                    repeat_number = h5_file.attrs.get('run repeat', 0)
                # clean the h5 file:
                temp_path = tempfilename()
                self.clean_h5_file(path, temp_path, repeat_number=repeat_number)
                try:
                    shutil.move(temp_path, path)
                except Exception:
                    msg = ('Couldn\'t delete failed run file %s, ' % path + 
                           'another process may be using it. Using alternate ' 
                           'filename for second attempt.')
                    logger.warning(msg, exc_info=True)
                    shutil.move(temp_path, path.replace('.h5','_retry.h5'))
                    path = path.replace('.h5','_retry.h5')
                # Put it back at the start of the queue:
                self.prepend(path)
                
                continue

            # CODEX CHANGE START: performance_hack branch
            # Reuse a front-panel snapshot only for the immediate next shot.
            # The normal post-experiment path still handles the final shot.
            self._performance_reuse_front_panel = (
                self._performance_cache_enabled
                and performance_eligible
                and queued_experiments
            )
            if not self._performance_reuse_front_panel:
                self._performance_front_panel_data = None
            # CODEX CHANGE END: performance_hack branch
            
            ##########################################################################################################################################
            #                                                        Analysis Submission                                                             #
            ########################################################################################################################################## 
            logger.info('All devices are back in static mode.')  

            # check for analysis Filters in Plugins
            send_to_analysis = True
            for callback in plugins.get_callbacks('analysis_cancel_send'):
                try:
                    if callback(path):
                        send_to_analysis = False
                        break
                except Exception:
                    logger.exception("Plugin callback raised an exception")

            # Submit to the analysis server
            if send_to_analysis:
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_analysis_submit_start', path)
                # CODEX CHANGE END: performance cache A/B diagnostics
                self.BLACS.analysis_submission.get_queue().put(['file', path])
                # CODEX CHANGE START: performance cache A/B diagnostics
                log_event(self._logger, 'queue_analysis_submit_end', path)
                # CODEX CHANGE END: performance cache A/B diagnostics

            ##########################################################################################################################################
            #                                                        Plugin callbacks                                                                #
            ########################################################################################################################################## 
            for callback in plugins.get_callbacks('shot_complete'):
                try:
                    callback(path)
                except Exception:
                    logger.exception("Plugin callback raised an exception")
            # CODEX CHANGE START: performance cache A/B diagnostics
            log_event(
                self._logger,
                'queue_shot_iteration_end',
                path,
                cache_enabled=self._performance_cache_enabled,
            )
            # CODEX CHANGE END: performance cache A/B diagnostics

            ##########################################################################################################################################
            #                                                        Repeat Experiment?                                                              #
            ##########################################################################################################################################
            # check for repeat Filters in Plugins
            repeat_shot = self.manager_repeat
            for callback in plugins.get_callbacks('shot_ignore_repeat'):
                try:
                    if callback(path):
                        repeat_shot = False
                        break
                except Exception:
                    logger.exception("Plugin callback raised an exception")

            if repeat_shot:
                if ((self.manager_repeat_mode == self.REPEAT_ALL) or
                    (self.manager_repeat_mode == self.REPEAT_LAST and inmain(self._model.rowCount) == 0)):
                    # Resubmit job to the bottom of the queue:
                    try:
                        message = self.process_request(path)
                    except Exception:
                        # TODO: make this error popup for the user
                        self._logger.exception('Failed to copy h5_file (%s) for repeat run'%s)
                    logger.info(message)      

            # self.set_status("Idle")
        logger.info('Stopping')

