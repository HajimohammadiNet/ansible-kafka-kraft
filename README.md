# Ansible Kafka KRaft Cluster

Production-oriented Ansible project for deploying Apache Kafka in **KRaft mode** on Ubuntu servers.

This repository supports:

- 3-node combined broker/controller clusters
- 5-node or 6-node clusters
- Dedicated controller nodes and dedicated broker nodes
- Per-node `node.id`
- Idempotent storage formatting
- Systemd-managed Kafka service
- OS tuning for Kafka
- Optional UFW rules
- Public, reusable inventory-driven structure

Kafka 4.x runs without ZooKeeper and uses KRaft metadata quorum. The official Apache Kafka quickstart currently uses Kafka `4.2.0` and requires Java 17+.

## Repository layout

```text
ansible-kafka-kraft/
├── ansible.cfg
├── requirements.yml
├── inventories/
│   └── prod/
│       ├── hosts.yml
│       └── group_vars/
│           ├── all.yml
│           └── kafka_nodes.yml
├── playbooks/
│   └── site.yml
└── roles/
    └── kafka/
        ├── defaults/main.yml
        ├── handlers/main.yml
        ├── meta/main.yml
        ├── tasks/
        │   ├── main.yml
        │   ├── preflight.yml
        │   ├── install.yml
        │   ├── tune.yml
        │   ├── configure.yml
        │   ├── format.yml
        │   ├── service.yml
        │   ├── firewall.yml
        │   └── validate.yml
        └── templates/
            ├── server.properties.j2
            └── kafka.service.j2
```

## Requirements

Control node:

```bash
sudo apt update
sudo apt install -y python3 python3-pip
pip3 install --user ansible
ansible-galaxy collection install -r requirements.yml
```

Managed nodes:

- Ubuntu 24.04 or compatible Ubuntu server
- SSH access from Ansible control node
- Sudo privileges

## Generate Kafka cluster ID

Generate this **once** and keep it forever for the cluster:

```bash
/opt/kafka/bin/kafka-storage.sh random-uuid
```

If Kafka is not installed anywhere yet, you can generate the UUID after the first package download, or from any temporary Kafka binary.

Then set it in:

```text
inventories/prod/group_vars/kafka_nodes.yml
```

```yaml
kafka_cluster_id: "YOUR_GENERATED_CLUSTER_UUID"
```

Do not change this value after formatting the cluster.

## Default 3-node combined broker/controller inventory

```yaml
all:
  children:
    kafka_nodes:
      children:
        kafka_brokers:
          hosts:
            rhk-kafka-01:
            rhk-kafka-02:
            rhk-kafka-03:
        kafka_controllers:
          hosts:
            rhk-kafka-01:
            rhk-kafka-02:
            rhk-kafka-03:

  hosts:
    rhk-kafka-01:
      ansible_host: 10.5.3.3
      kafka_node_id: 1
      kafka_advertised_host: 10.5.3.3
    rhk-kafka-02:
      ansible_host: 10.5.3.4
      kafka_node_id: 2
      kafka_advertised_host: 10.5.3.4
    rhk-kafka-03:
      ansible_host: 10.5.3.5
      kafka_node_id: 3
      kafka_advertised_host: 10.5.3.5
```

This creates:

```text
rhk-kafka-01 = broker + controller
rhk-kafka-02 = broker + controller
rhk-kafka-03 = broker + controller
```

## Example: 5-node cluster with dedicated controllers

Recommended for larger production clusters:

```yaml
all:
  children:
    kafka_nodes:
      children:
        kafka_controllers:
          hosts:
            kafka-ctrl-01:
            kafka-ctrl-02:
            kafka-ctrl-03:
        kafka_brokers:
          hosts:
            kafka-broker-01:
            kafka-broker-02:

  hosts:
    kafka-ctrl-01:
      ansible_host: 10.5.3.3
      kafka_node_id: 1
      kafka_advertised_host: 10.5.3.3
    kafka-ctrl-02:
      ansible_host: 10.5.3.4
      kafka_node_id: 2
      kafka_advertised_host: 10.5.3.4
    kafka-ctrl-03:
      ansible_host: 10.5.3.5
      kafka_node_id: 3
      kafka_advertised_host: 10.5.3.5
    kafka-broker-01:
      ansible_host: 10.5.3.10
      kafka_node_id: 4
      kafka_advertised_host: 10.5.3.10
    kafka-broker-02:
      ansible_host: 10.5.3.11
      kafka_node_id: 5
      kafka_advertised_host: 10.5.3.11
```

## Example: 6-node cluster with 3 controllers and 3 brokers

```yaml
all:
  children:
    kafka_nodes:
      children:
        kafka_controllers:
          hosts:
            kafka-ctrl-01:
            kafka-ctrl-02:
            kafka-ctrl-03:
        kafka_brokers:
          hosts:
            kafka-broker-01:
            kafka-broker-02:
            kafka-broker-03:
```

For this topology, keep replication factor at 3:

```yaml
kafka_default_replication_factor: 3
kafka_min_insync_replicas: 2
kafka_offsets_topic_replication_factor: 3
kafka_transaction_state_log_replication_factor: 3
kafka_transaction_state_log_min_isr: 2
```

## Deploy

Check connectivity:

```bash
ansible all -m ping
```

Run the playbook:

```bash
ansible-playbook playbooks/site.yml
```

Limit to Kafka nodes:

```bash
ansible-playbook playbooks/site.yml --limit kafka_nodes
```

## Verify

From any Kafka node:

```bash
/opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server 10.5.5.121:9092
```

Create a test topic:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 10.5.5.121:9092 \
  --create \
  --topic test-topic \
  --partitions 3 \
  --replication-factor 3
```

Describe it:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 10.5.5.121:9092 \
  --describe \
  --topic test-topic
```

## Important variables

| Variable | Default | Description |
|---|---:|---|
| `kafka_version` | `4.2.0` | Kafka version to install |
| `kafka_scala_version` | `2.13` | Kafka Scala artifact version |
| `kafka_cluster_id` | required | KRaft cluster UUID |
| `kafka_broker_port` | `9092` | Kafka client/broker listener |
| `kafka_controller_port` | `9093` | KRaft controller listener |
| `kafka_heap_opts` | `-Xms2G -Xmx2G` | JVM heap |
| `kafka_data_dir` | `/var/lib/kafka/data` | Kafka data directory |
| `kafka_log_retention_hours` | `168` | Default retention in hours |
| `kafka_manage_ufw` | `false` | Enable UFW rule management |

## Extra Kafka properties

You can append custom Kafka properties without editing the template:

```yaml
kafka_extra_server_properties:
  auto.create.topics.enable: "false"
  delete.topic.enable: "true"
  message.max.bytes: "10485760"
```

## Upgrade notes

Change:

```yaml
kafka_version: "x.y.z"
kafka_download_url: "https://downloads.apache.org/kafka/{{ kafka_version }}/kafka_{{ kafka_scala_version }}-{{ kafka_version }}.tgz"
```

Then run:

```bash
ansible-playbook playbooks/site.yml
```

For production, do rolling upgrades broker by broker and controller by controller according to Apache Kafka upgrade guidance.

## Safety notes

- The role formats storage only if `{{ kafka_data_dir }}/meta.properties` does not exist.
- Never change `kafka_cluster_id` after the cluster is formatted.
- Prefer 3 or 5 KRaft controllers.
- Do not expose port `9093` to Kafka clients.
- This example uses PLAINTEXT. For production, add TLS, SASL/SCRAM, and ACLs.

## License

MIT
