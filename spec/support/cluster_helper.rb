# frozen_string_literal: true

# Steps the specs that lose a server of the shared cluster have in common.
module ClusterHelper
  def cluster
    SharedNatsServer.cluster
  end

  # A stream held by all three servers.
  def replicated_stream
    connect(cluster.uris, reconnect: ClientHelper::FAST_RECONNECT)
      .jetstream(timeout: 10).create_stream(name: name, subjects: ["#{name}.>"], replicas: 3)
  end

  # While an election is on an info request is refused or not answered at all, hence the short timeout.
  def leader_of(resource, other_than: nil)
    eventually(timeout: 15) do
      leader = resource.info(timeout: 1).cluster&.fetch("leader", nil)
      leader unless leader == other_than
    rescue Tether::Error
      nil
    end
  end

  # Publishes through an election; the message ids keep a retried publish from being stored twice.
  def store_replicated(stream, range)
    range.each do |index|
      stream.jetstream.publish("#{name}.a", "m#{index}", msg_id: "#{name}-#{index}", timeout: 20, retries: 40)
    end
  end
end
