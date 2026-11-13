/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import { describe, it, expect, vi } from 'vitest';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { AppChromeProvider } from '../contexts/AppChromeContext';
import ProjectsPage from './ProjectsPage';
import { listProjectHealth } from '../api/projects';
import type { Project } from '../types';

const project = {
  id: 'p1', name: 'Alpha Project', tags: [], owner: 'me', isPublic: false, sharedWith: [],
  datasets: [], savedQueryIds: [], visualizationIds: [], dashboardIds: [], wikiPages: [],
  createdAt: 1, updatedAt: 1,
} as Project;

vi.mock('../api/projects', () => ({
  getProjects: vi.fn(async () => [project]),
  getFavorites: vi.fn(async () => []),
  createProject: vi.fn(),
  deleteProject: vi.fn(),
  restoreProject: vi.fn(),
  updateProject: vi.fn(),
  toggleFavorite: vi.fn(),
  listProjectHealth: vi.fn(async () => []),
}));

function Location() {
  return <div data-testid="location">{useLocation().pathname}</div>;
}

describe('ProjectsPage', () => {
  it('opens a project on its Conversations tab', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <AppChromeProvider>
          <MemoryRouter
            initialEntries={['/projects']}
            future={{ v7_startTransition: true, v7_relativeSplatPath: true }}
          >
            <ProjectsPage />
            <Location />
          </MemoryRouter>
        </AppChromeProvider>
      </QueryClientProvider>,
    );

    fireEvent.click(await screen.findByText('Alpha Project'));
    expect(screen.getByTestId('location')).toHaveTextContent('/projects/p1/chat');
  });

  function renderPage() {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <AppChromeProvider>
          <MemoryRouter
            initialEntries={['/projects']}
            future={{ v7_startTransition: true, v7_relativeSplatPath: true }}
          >
            <ProjectsPage />
            <Location />
          </MemoryRouter>
        </AppChromeProvider>
      </QueryClientProvider>,
    );
  }

  const driftEntry = {
    projectId: 'p1',
    level: 'alert' as const,
    summary: '1 model drifting, 1 workflow failing',
    items: [
      { kind: 'model', id: 'm1', label: 'churn model', link: '/projects/p1/models?model=m1' },
      { kind: 'workflow', id: 'w1', label: 'nightly load', link: '/projects/p1/workflows/w1' },
    ],
  };

  it('shows no health mark on a clean project', async () => {
    vi.mocked(listProjectHealth).mockResolvedValue([
      { projectId: 'p1', level: 'ok', summary: '', items: [] },
    ]);
    renderPage();
    await screen.findByText('Alpha Project');
    await waitFor(() => expect(listProjectHealth).toHaveBeenCalled());
    expect(document.querySelector('.project-tile-health')).toBeNull();
  });

  it('shows an alert ribbon naming what is wrong on a project with a drifting model', async () => {
    vi.mocked(listProjectHealth).mockResolvedValue([driftEntry]);
    renderPage();
    const ribbon = await screen.findByText('1 model drifting, 1 workflow failing');
    const box = ribbon.closest('.project-tile-health') as HTMLElement;
    expect(box).toHaveClass('is-alert');
    expect(box).toHaveTextContent('Needs attention:');
  });

  it('shows a warn ribbon for a degraded project', async () => {
    vi.mocked(listProjectHealth).mockResolvedValue([
      { ...driftEntry, level: 'warn', summary: '1 workflow degraded', items: [] },
    ]);
    renderPage();
    const box = (await screen.findByText('1 workflow degraded')).closest('.project-tile-health');
    expect(box).toHaveClass('is-warn');
    expect(box).toHaveTextContent('Degraded:');
  });

  it("navigates to the project's Models tab when the model ribbon is clicked", async () => {
    vi.mocked(listProjectHealth).mockResolvedValue([driftEntry]);
    renderPage();
    fireEvent.click(await screen.findByText('churn model'));
    expect(screen.getByTestId('location')).toHaveTextContent('/projects/p1/models');
    expect(screen.getByTestId('location')).not.toHaveTextContent('/chat');
  });

  it("navigates to the workflow's run log when the workflow ribbon is clicked", async () => {
    vi.mocked(listProjectHealth).mockResolvedValue([driftEntry]);
    renderPage();
    fireEvent.click(await screen.findByText('nightly load'));
    expect(screen.getByTestId('location')).toHaveTextContent('/projects/p1/workflows/w1');
  });

  it('activates a ribbon item from the keyboard without opening the project', async () => {
    vi.mocked(listProjectHealth).mockResolvedValue([driftEntry]);
    renderPage();
    const item = await screen.findByRole('button', { name: 'Open churn model' });
    item.focus();
    await userEvent.keyboard('{Enter}');
    expect(screen.getByTestId('location')).toHaveTextContent('/projects/p1/models');
    expect(screen.getByTestId('location')).not.toHaveTextContent('/chat');
  });

  it('survives a health entry with no items and a non-array body', async () => {
    vi.mocked(listProjectHealth).mockResolvedValue([
      { projectId: 'p1', level: 'warn', summary: '1 model drifting' } as never,
    ]);
    renderPage();
    expect(await screen.findByText('1 model drifting')).toBeInTheDocument();
  });

  it('ignores a health body that is not an array', async () => {
    vi.mocked(listProjectHealth).mockResolvedValue({} as never);
    renderPage();
    expect(await screen.findByText('Alpha Project')).toBeInTheDocument();
  });

  it('renders the tiles when the health request fails', async () => {
    vi.mocked(listProjectHealth).mockRejectedValue(new Error('boom'));
    renderPage();
    expect(await screen.findByText('Alpha Project')).toBeInTheDocument();
    await waitFor(() => expect(listProjectHealth).toHaveBeenCalled());
    expect(document.querySelector('.project-tile-health')).toBeNull();
  });
});
