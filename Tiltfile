load('ext://helm_resource', 'helm_resource', 'helm_repo')
load('ext://namespace', 'namespace_create')

# Build the Docker image with live code sync
docker_build(
    'message-queue',
    '.',
    dockerfile='Dockerfile',
    live_update=[
        sync('./src', '/app/src'),
        run('cd /app && npm run build', trigger=['./src']),
    ],
)

# Deploy via Helm chart
k8s_yaml(helm(
    './helm/message-queue',
    name='mq',
    values=['./helm/message-queue/values.yaml'],
    set=[
        'image.pullPolicy=Never',
    ],
))

# Group resources for the Tilt UI
k8s_resource(
    'mq-message-queue',
    port_forwards=[
        port_forward(3000, 3000, name='HTTP API'),
        port_forward(5179, 5179, name='Admin UI'),
    ],
    labels=['message-queue'],
)

k8s_resource(
    'mq-message-queue-headless',
    labels=['message-queue'],
)

# Development testing buttons
local_resource(
    'scale-up',
    cmd='kubectl scale statefulset mq-message-queue --replicas=5',
    auto_init=False,
    trigger_mode=TRIGGER_MODE_MANUAL,
    labels=['dev-ops'],
)

local_resource(
    'scale-down',
    cmd='kubectl scale statefulset mq-message-queue --replicas=1',
    auto_init=False,
    trigger_mode=TRIGGER_MODE_MANUAL,
    labels=['dev-ops'],
)

local_resource(
    'trigger-failover',
    cmd='kubectl delete pod mq-message-queue-0',
    auto_init=False,
    trigger_mode=TRIGGER_MODE_MANUAL,
    labels=['dev-ops'],
)

local_resource(
    'run-load-test',
    cmd='npm run test:benchmarks',
    auto_init=False,
    trigger_mode=TRIGGER_MODE_MANUAL,
    labels=['dev-ops'],
)
