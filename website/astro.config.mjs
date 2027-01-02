// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import darkThemeS from './src/themes/dark-theme-s.json';

// https://astro.build/config
export default defineConfig({
	site: 'https://suleymanozkeskin.github.io',
	base: '/perennial',
	redirects: {
		// A Rust page that stated behaviour of the core redirects to the shared page.
		// Astro writes a destination as given, so each one starts with the base path.
		'/rust/concepts/architecture': '/perennial/concepts/architecture/',
		'/rust/concepts/queue-modes': '/perennial/concepts/queue-modes/',
		'/rust/concepts/task-lifecycle': '/perennial/concepts/task-lifecycle/',
		'/rust/concepts/workflows/workflow-semantics': '/perennial/concepts/workflows/workflow-semantics/',
		'/rust/internals/database-schema': '/perennial/internals/database-schema/',
		'/rust/internals/performance': '/perennial/internals/performance/',
		'/rust/internals/operational-indexes': '/perennial/internals/operational-indexes/',
		'/rust/monitoring/action-semantics': '/perennial/monitoring/action-semantics/',
		'/rust/monitoring/web-ui-overview': '/perennial/monitoring/web-ui-overview/',
		'/rust/operations/autovacuum-tuning': '/perennial/operations/autovacuum-tuning/',
		'/rust/workers/heartbeats-recovery': '/perennial/workers/heartbeats-recovery/',
		'/rust/workers/worker-architecture': '/perennial/workers/worker-architecture/',
		'/rust/scheduling/scheduler-overview': '/perennial/scheduling/scheduler-overview/',
		'/rust/questions-and-answers': '/perennial/questions-and-answers/',
		// The removed Syce Overview page redirects to the web UI page.
		'/monitoring/syce-overview': '/perennial/monitoring/web-ui-overview/',
		'/rust/monitoring/syce-overview': '/perennial/monitoring/web-ui-overview/',
		// A Rust API page that the 0.8.0 client replaced redirects to its new page.
		'/rust/tasks/error-handling': '/perennial/rust/tasks/errors/',
		'/rust/tasks/retry-policy': '/perennial/rust/tasks/defining-tasks/',
		'/rust/concepts/result-handling': '/perennial/rust/tasks/retrieving-results/',
		'/rust/configuration/broker-config': '/perennial/rust/configuration/app-config/',
		'/rust/configuration/recovery-config': '/perennial/rust/configuration/app-config/',
		'/rust/configuration/retention-config': '/perennial/rust/configuration/app-config/',
		'/rust/monitoring/broker-methods': '/perennial/rust/monitoring/health-reads/',
		'/rust/workers/concurrency': '/perennial/workers/concurrency/',
		'/rust/internals/serialization': '/perennial/internals/serialization/',
		'/rust/scheduling/schedule-patterns': '/perennial/rust/scheduling/schedule-config/',
		'/rust/monitoring/web-ui-deployment': '/perennial/rust/monitoring/web-ui-mount/',
		'/rust/operations/cutover-runbook': '/perennial/rust/migrations/switching-to-0-8-0/',
		// A page of 0.8.2 that has no page in 0.9.0 redirects to the page that holds its subject now.
		'/concepts/workflows/typed-node-builder': '/perennial/concepts/workflows/graphs/',
		'/concepts/workflows/workflow-api': '/perennial/concepts/workflows/graphs/',
		'/configuration/recovery-config': '/perennial/workers/heartbeats-recovery/',
		'/operations/atomic-enqueue-and-topology': '/perennial/operations/send-in-your-transaction/',
		'/operations/code-change-examples': '/perennial/operations/deploying-code-changes/',
		'/operations/rerun-in-your-transaction': '/perennial/operations/send-in-your-transaction/',
		'/quick-start/01-configuring-perennial': '/perennial/quick-start/getting-started/',
		'/quick-start/02-producing-tasks': '/perennial/tasks/sending-tasks/',
		'/quick-start/03-defining-workflows': '/perennial/quick-start/first-graph/',
		'/quick-start/04-scheduling': '/perennial/scheduling/schedule-config/',
		'/quick-start/05-workflow-patterns': '/perennial/concepts/workflows/workflow-examples/',
		'/quick-start/06-showcase': '/perennial/quick-start/getting-started/',
		'/tasks/error-types': '/perennial/tasks/errors/',
		'/tasks/task-types': '/perennial/tasks/defining-tasks/',
		'/workers/worker-profiles': '/perennial/quick-start/running-a-worker/',
	},
	integrations: [
		starlight({
			title: 'Perennial',
			logo: {
				src: '../docs/assets/readme/hero.png',
				alt: 'Perennial',
				replacesTitle: true,
			},
			head: [
				{
					tag: 'script',
					attrs: { src: '/perennial/scripts/page-search.js', defer: true },
				},
				{
					tag: 'meta',
					attrs: {
						name: 'description',
						content: 'PostgreSQL-backed background task queue and workflow engine for Python, Rust and TypeScript.',
					},
				},
			],
			components: {
				ThemeSelect: './src/components/ThemeSelect.astro',
			},
			customCss: ['./src/styles/custom.css'],
			// Labels the titles of the client API pages, marks the shared pages, and keeps
			// previous/next links within one section.
			routeMiddleware: './src/routeData.ts',
			expressiveCode: {
				themes: [darkThemeS],
				styleOverrides: {
					borderColor: 'rgba(0, 255, 170, 0.4)',
					borderWidth: '2px',
					// Expressive Code derives a frame's outer radius as
					// `borderRadius + borderWidth`, so 6 + 2 lands on the 8px
					// --radius-md in src/styles/custom.css and the code blocks
					// match the cards. EC builds its frames outside that
					// stylesheet, so the value is duplicated here, not referenced.
					borderRadius: '6px',
				},
			},
			social: [
				{ icon: 'github', label: 'GitHub', href: 'https://github.com/suleymanozkeskin/perennial' },
			],
			// Four sections: shared behaviour pages for every client, then the API
			// pages of each client. The `section` frontmatter of a page outside rust/
			// and typescript/ names its section; src/routeData.ts reads it.
			sidebar: [
				{
					label: 'Shared: Behaviour',
					items: [
						{
							label: 'Concepts',
							items: [
								{ label: 'Architecture', slug: 'concepts/architecture' },
								{ label: 'Task Lifecycle', slug: 'concepts/task-lifecycle' },
								{ label: 'Queues', slug: 'concepts/queue-modes' },
								{ label: 'Guarantees', slug: 'concepts/guarantees' },
							],
						},
						{
							label: 'Tasks',
							items: [
								{ label: 'Errors Reference', slug: 'tasks/errors' },
								{ label: 'Fencing Token', slug: 'concepts/fencing-token' },
							],
						},
						{
							label: 'Workflows',
							items: [
								{ label: 'Workflow Semantics', slug: 'concepts/workflows/workflow-semantics' },
							],
						},
						{
							label: 'Workers',
							items: [
								{ label: 'Worker Architecture', slug: 'workers/worker-architecture' },
								{ label: 'Choosing an Execution Mode', slug: 'workers/execution-modes' },
								{ label: 'Concurrency', slug: 'workers/concurrency' },
								{ label: 'Heartbeats & Recovery', slug: 'workers/heartbeats-recovery' },
							],
						},
						{
							label: 'Configuration',
							items: [
								{ label: 'Remote PostgreSQL', slug: 'configuration/remote-postgres' },
								{ label: 'Database TLS and Rights', slug: 'configuration/database-tls-and-rights' },
								{ label: 'Retention Config', slug: 'configuration/retention-config' },
							],
						},
						{
							label: 'Scheduling',
							items: [
								{ label: 'Scheduler Overview', slug: 'scheduling/scheduler-overview' },
							],
						},
						{
							label: 'Monitoring',
							items: [
								{ label: 'Worker & Database Health', slug: 'monitoring/worker-health' },
								{ label: 'Web UI Overview', slug: 'monitoring/web-ui-overview' },
								{ label: 'Web UI Deployment & Auth', slug: 'monitoring/web-ui-deployment' },
								{ label: 'Action Semantics', slug: 'monitoring/action-semantics' },
							],
						},
						{
							label: 'Observability',
							items: [
								{ label: 'Overview', slug: 'observability/overview' },
								{ label: 'Metrics', slug: 'observability/metrics' },
								{ label: 'Metric Reference', slug: 'observability/metric-reference' },
								{ label: 'Fleet Collector', slug: 'observability/fleet-collector' },
								{ label: 'OpenTelemetry Collector', slug: 'observability/opentelemetry-collector' },
								{ label: 'Tracing', slug: 'observability/tracing' },
								{ label: 'Logs', slug: 'observability/logs' },
								{ label: 'Lifecycle Events', slug: 'observability/events' },
								{ label: 'Dashboards and Alerts', slug: 'observability/dashboards-and-alerts' },
								{ label: 'Deployment', slug: 'observability/deployment' },
							],
						},
						{
							label: 'Operations',
							items: [
								{ label: 'Deploy Checklist', slug: 'operations/deploy-checklist' },
								{ label: 'Rolling Deploys', slug: 'operations/rolling-deploys' },
								{ label: 'Deployment Topology', slug: 'operations/deployment-topology' },
								{ label: 'Versions and Breaking Changes', slug: 'operations/versions-and-breaking-changes' },
								{ label: 'Upgrading the Release Line', slug: 'operations/upgrading-the-release-line' },
								{ label: 'Deploying Code Changes', slug: 'operations/deploying-code-changes' },
								{ label: 'Autovacuum Tuning', slug: 'operations/autovacuum-tuning' },
								{ label: 'App Outbox SQL', slug: 'operations/app-outbox-ddl' },
								{ label: 'PgBouncer', slug: 'troubleshooting/pgbouncer' },
							],
						},
						{
							label: 'Internals',
							items: [
								{ label: 'Database Schema', slug: 'internals/database-schema' },
								{ label: 'Performance', slug: 'internals/performance' },
								{ label: 'Serialization', slug: 'internals/serialization' },
								{ label: 'Operational Indexes', slug: 'internals/operational-indexes' },
							],
						},
						{ label: 'Benchmarks', slug: 'benchmarks' },
						{ label: 'Questions & Answers', slug: 'questions-and-answers' },
					],
				},
				{
					label: 'Python API',
					items: [
						{
							label: 'Quick Start',
							items: [
								{ label: 'Getting Started', slug: 'quick-start/getting-started' },
								{ label: 'First Graph', slug: 'quick-start/first-graph' },
								{ label: 'First Durable Function', slug: 'quick-start/first-durable-function' },
								{ label: 'Running a Worker', slug: 'quick-start/running-a-worker' },
							],
						},
						{
							label: 'Tasks',
							items: [
								{ label: 'Defining Tasks', slug: 'tasks/defining-tasks' },
								{ label: 'Sending Tasks', slug: 'tasks/sending-tasks' },
								{ label: 'Retrieving Results', slug: 'tasks/retrieving-results' },
								{ label: 'Retry Policy', slug: 'tasks/retry-policy' },
								{ label: 'Error Handling', slug: 'tasks/error-handling' },
								{ label: 'Outcomes', slug: 'concepts/result-handling' },
							],
						},
						{
							label: 'Workflows',
							items: [
								{ label: 'Durable Functions', slug: 'concepts/workflows/durable-functions' },
								{ label: 'Graphs', slug: 'concepts/workflows/graphs' },
								{ label: 'Signals', slug: 'concepts/workflows/signals' },
								{ label: 'Child Workflows', slug: 'concepts/workflows/subworkflows' },
								{ label: 'Workflow Examples', slug: 'concepts/workflows/workflow-examples' },
								{ label: 'Start a Workflow Once', slug: 'guides/start-workflow-once' },
								{ label: 'Crash-Safe Multi-Step Work', slug: 'guides/crash-safe-multi-step-work' },
							],
						},
						{
							label: 'Configuration',
							items: [
								{ label: 'App Config', slug: 'configuration/app-config' },
								{ label: 'Database Config', slug: 'configuration/broker-config' },
								{ label: 'Broker Connections', slug: 'configuration/broker-connections' },
							],
						},
						{
							label: 'Workers',
							items: [
								{ label: 'Shared Async Tasks', slug: 'workers/shared-async-tasks' },
								{ label: 'Shared Thread Tasks', slug: 'workers/shared-thread-tasks' },
								{ label: 'Child-Process Hooks', slug: 'workers/child-process-hooks' },
								{ label: 'Event Handlers', slug: 'workers/event-handlers' },
							],
						},
						{
							label: 'Scheduling',
							items: [
								{ label: 'Schedule Patterns', slug: 'scheduling/schedule-patterns' },
								{ label: 'Schedule Config', slug: 'scheduling/schedule-config' },
							],
						},
						{
							label: 'Monitoring',
							items: [
								{ label: 'Health Reads', slug: 'monitoring/health-reads' },
								{ label: 'Queues, Limits & Feed', slug: 'monitoring/broker-methods' },
								{ label: 'Web UI Mount', slug: 'monitoring/web-ui-mount' },
							],
						},
						{
							label: 'Observability',
							items: [
								{ label: 'Tracing Setup', slug: 'observability/tracing-setup' },
								{ label: 'Log Setup', slug: 'observability/log-setup' },
							],
						},
						{
							label: 'Operations',
							items: [
								{ label: 'Send in Your Transaction', slug: 'operations/send-in-your-transaction' },
								{ label: 'Async Frameworks', slug: 'guides/async-frameworks' },
								{ label: 'Send from an HTTP Route', slug: 'guides/send-from-http-route' },
								{ label: 'Testing', slug: 'operations/testing' },
								{ label: 'CLI Reference', slug: 'cli' },
							],
						},
					],
				},
				{
					// The API of the Rust client. Every slug is under rust/.
					label: 'Rust API',
					items: [
						{ label: 'Overview', slug: 'rust' },
						{
							label: 'Quick Start',
							items: [
								{ label: 'Getting Started', slug: 'rust/quick-start/getting-started' },
								{ label: 'Configuring Perennial', slug: 'rust/quick-start/01-configuring-perennial' },
								{ label: 'Producing Tasks', slug: 'rust/quick-start/02-producing-tasks' },
								{ label: 'Defining Workflows', slug: 'rust/quick-start/03-defining-workflows' },
								{ label: 'Scheduling', slug: 'rust/quick-start/04-scheduling' },
								{ label: 'Workflow Patterns', slug: 'rust/quick-start/05-workflow-patterns' },
								{ label: 'Showcase Application', slug: 'rust/quick-start/06-showcase' },
							],
						},
						{
							label: 'Tasks',
							items: [
								{ label: 'Defining Tasks', slug: 'rust/tasks/defining-tasks' },
								{ label: 'Task Errors', slug: 'rust/tasks/errors' },
								{ label: 'Sending Tasks', slug: 'rust/tasks/sending-tasks' },
								{ label: 'Retrieving Results', slug: 'rust/tasks/retrieving-results' },
								{ label: 'Blocking API', slug: 'rust/tasks/blocking-api' },
							],
						},
						{
							label: 'Workflows',
							items: [
								{ label: 'Workflow API', slug: 'rust/concepts/workflows/workflow-api' },
								{ label: 'Typed Node Builder', slug: 'rust/concepts/workflows/typed-node-builder' },
								{ label: 'Subworkflows', slug: 'rust/concepts/workflows/subworkflows' },
								{ label: 'Crash-Safe Multi-Step Work', slug: 'rust/guides/crash-safe-multi-step-work' },
							],
						},
						{
							label: 'Configuration',
							items: [
								{ label: 'App Config', slug: 'rust/configuration/app-config' },
							],
						},
						{
							label: 'Workers',
							items: [
								{ label: 'Worker Setup', slug: 'rust/workers/worker-setup' },
							],
						},
						{
							label: 'Scheduling',
							items: [
								{ label: 'Schedule Config', slug: 'rust/scheduling/schedule-config' },
							],
						},
						{
							label: 'Monitoring',
							items: [
								{ label: 'Health Reads', slug: 'rust/monitoring/health-reads' },
								{ label: 'Monitoring Queries', slug: 'rust/monitoring/monitoring-queries' },
								{ label: 'Web UI Mount', slug: 'rust/monitoring/web-ui-mount' },
								{ label: 'Event Handlers', slug: 'rust/monitoring/event-handlers' },
							],
						},
						{
							label: 'Observability',
							items: [
								{ label: 'Tracing Setup', slug: 'rust/observability/tracing-setup' },
							],
						},
						{
							label: 'Operations',
							items: [
								{ label: 'Send in Your Transaction', slug: 'rust/operations/send-in-your-transaction' },
								{ label: 'Rerun in Your Transaction', slug: 'rust/operations/rerun-in-your-transaction' },
								{ label: 'Async Frameworks', slug: 'rust/guides/async-frameworks' },
								{ label: 'Send from an HTTP Route', slug: 'rust/guides/send-from-http-route' },
								{ label: 'Testing', slug: 'rust/operations/testing' },
								{ label: 'CLI Reference', slug: 'rust/cli' },
							],
						},
						{
							label: 'Migrations',
							items: [
								{ label: 'Switching to 0.8.0', slug: 'rust/migrations/switching-to-0-8-0' },
								{ label: 'Switching to 0.8.2', slug: 'rust/migrations/switching-to-0-8-2' },
							],
						},
					],
				},
				{
					// The API of the TypeScript client. Every slug is under typescript/.
					label: 'TypeScript API',
					items: [
						{ label: 'Overview', slug: 'typescript' },
						{
							label: 'Quick Start',
							items: [
								{ label: 'Installation', slug: 'typescript/installation' },
								{ label: 'Getting Started', slug: 'typescript/quick-start/getting-started' },
								{ label: 'First Graph', slug: 'typescript/quick-start/first-graph' },
								{ label: 'First Durable Function', slug: 'typescript/quick-start/first-durable-function' },
								{ label: 'Running a Worker', slug: 'typescript/quick-start/running-a-worker' },
							],
						},
						{
							label: 'Tasks',
							items: [
								{ label: 'Wire Types', slug: 'typescript/tasks/wire-types' },
								{ label: 'Defining Tasks', slug: 'typescript/tasks/defining-tasks' },
								{ label: 'Task Errors', slug: 'typescript/tasks/errors' },
								{ label: 'Sending Tasks', slug: 'typescript/tasks/sending-tasks' },
								{ label: 'Retrieving Results', slug: 'typescript/tasks/retrieving-results' },
								{ label: 'Retry Policy', slug: 'typescript/tasks/retry-policy' },
								{ label: 'Cancellation', slug: 'typescript/tasks/cancellation' },
							],
						},
						{
							label: 'Workflows',
							items: [
								{ label: 'Workflow API', slug: 'typescript/concepts/workflows/workflow-api' },
								{ label: 'Subworkflows', slug: 'typescript/concepts/workflows/subworkflows' },
								{ label: 'Durable Functions', slug: 'typescript/concepts/workflows/durable-functions' },
								{ label: 'Signals', slug: 'typescript/concepts/workflows/signals' },
							],
						},
						{
							label: 'Configuration',
							items: [
								{ label: 'App Config', slug: 'typescript/configuration/app-config' },
							],
						},
						{
							label: 'Workers',
							items: [
								{ label: 'Worker Setup', slug: 'typescript/workers/worker-setup' },
								{ label: 'Execution Modes', slug: 'typescript/workers/thread-seats' },
							],
						},
						{
							label: 'Scheduling',
							items: [
								{ label: 'Schedule Config', slug: 'typescript/scheduling/schedule-config' },
							],
						},
						{
							label: 'Monitoring',
							items: [
								{ label: 'Health Reads', slug: 'typescript/monitoring/health-reads' },
								{ label: 'Monitoring Queries', slug: 'typescript/monitoring/monitoring-queries' },
								{ label: 'Web UI Mount', slug: 'typescript/monitoring/web-ui-mount' },
								{ label: 'Event Handlers', slug: 'typescript/monitoring/event-handlers' },
							],
						},
						{
							label: 'Observability',
							items: [
								{ label: 'Telemetry Setup', slug: 'typescript/observability/tracing-setup' },
							],
						},
						{
							label: 'Operations',
							items: [
								{ label: 'Send in Your Transaction', slug: 'typescript/operations/send-in-your-transaction' },
								{ label: 'Rerun', slug: 'typescript/operations/rerun' },
								{ label: 'Frameworks', slug: 'typescript/guides/frameworks' },
								{ label: 'Testing', slug: 'typescript/operations/testing' },
								{ label: 'CLI Reference', slug: 'typescript/cli' },
							],
						},
					],
				},
				{
					label: 'Migrations',
					items: [
						{ label: 'Migrating to 0.1.2', slug: 'migrations/migration-to-0-1-2' },
						{ label: 'Migrating to 0.5.0', slug: 'migrations/migration-to-0-5-0' },
						{ label: 'Migrating to 0.6.0', slug: 'migrations/migration-to-0-6-0' },
						{ label: 'Migrating to 0.7.0', slug: 'migrations/migration-to-0-7-0' },
						{ label: 'Migrating to 0.8.0', slug: 'migrations/migration-to-0-8-0' },
						{ label: 'Migrating to 0.8.2', slug: 'migrations/migration-to-0-8-2' },
						{ label: 'Migrating to 0.9.0', slug: 'migrations/migration-to-0-9-0' },
						{ label: 'Migrating to 0.10.0', slug: 'migrations/migration-to-0-10-0' },
					],
				},
				{
					label: 'Changelog',
					items: [
						{ label: 'Changelog', slug: 'changelog' },
					],
				},
				],
		}),
	],
});
