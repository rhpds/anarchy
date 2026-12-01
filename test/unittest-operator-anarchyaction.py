#!/usr/bin/env python

import asyncio
import unittest
import sys
sys.path.append('../operator')

import kubernetes_asyncio

from unittest.mock import AsyncMock, patch
from anarchyaction import AnarchyAction
from anarchysubject import AnarchySubject

class TestAnarchyAction(unittest.TestCase):
    def setUp(self):
        self.anarchy_action = AnarchyAction(
            annotations = {},
            labels = {},
            meta = {'creationTimestamp': '2026-11-01T00:00:00Z'},
            name = 'test-action',
            namespace = 'anarchy',
            spec = {'action': 'destroy'},
            status = {
                'state': 'running',
                'runRef': {'name': 'test-run'},
                'runScheduled': '2026-11-01T00:00:00Z',
            },
            uid = '00000000-0000-0000-0000-000000000000'
        )
        self.anarchy_subject = AnarchySubject(
            annotations = {},
            labels = {},
            meta = {'creationTimestamp': '2026-11-01T00:00:00Z'},
            name = 'test-subject',
            namespace = 'anarchy',
            spec = {'governor': 'test-governor'},
            status = {'activeAction': {'name': 'test-action'}},
            uid = '00000000-0000-0000-0000-000000000001'
        )

    def test_manage_reschedules_action_when_run_is_missing(self):
        with patch(
            'anarchyrun.AnarchyRun.get',
            new_callable = AsyncMock,
            side_effect = kubernetes_asyncio.client.rest.ApiException(status=404),
        ), patch.object(
            self.anarchy_action, 'reschedule', new_callable = AsyncMock
        ) as reschedule:
            asyncio.run(self.anarchy_action.manage(self.anarchy_subject))
        reschedule.assert_awaited_once()

    def test_manage_leaves_action_alone_when_run_exists(self):
        with patch(
            'anarchyrun.AnarchyRun.get',
            new_callable = AsyncMock,
        ) as get_run, patch.object(
            self.anarchy_action, 'reschedule', new_callable = AsyncMock
        ) as reschedule:
            asyncio.run(self.anarchy_action.manage(self.anarchy_subject))
        get_run.assert_awaited_once_with('test-run')
        reschedule.assert_not_awaited()

if __name__ == '__main__':
    unittest.main()
