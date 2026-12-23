# frozen_string_literal: true

require "securerandom"

# Three nats-servers with JetStream, routed to each other over a Docker
# network of their own and advertising the ports published on this host.
class NatsCluster
  SIZE = 3
  CONFIG = <<~CONFIG
    server_name: "n%<index>d"
    client_advertise: "127.0.0.1:%<port>d"
    jetstream { store_dir: "/data" }
    cluster {
      name: "tether-spec"
      listen: "0.0.0.0:6222"
      routes: [%<routes>s]
    }
  CONFIG

  attr_reader :servers

  def initialize
    @network = "tether-spec-#{SecureRandom.hex(4)}"
    @servers = Array.new(SIZE) { NatsServer.new(network: @network) }
    routes = @servers.map { |server| %("nats://#{server.name}:6222") }.join(", ")
    @servers.each_with_index do |server, index|
      server.config = format(CONFIG, index: index + 1, port: server.port, routes: routes)
    end
  end

  def start
    system("docker", "network", "create", @network, out: File::NULL, exception: true)
    @servers.each(&:start)
    wait_for_jetstream
    self
  end

  def stop
    @servers.each(&:stop)
    system("docker", "network", "rm", @network, out: File::NULL, err: File::NULL)
  end

  def uris
    @servers.map(&:uri)
  end

  # @param name [String] a server name from INFO or from a stream's cluster info
  def server(name)
    @servers.fetch(Integer(name.delete_prefix("n")) - 1)
  end

  # Kills one server for the length of the block.
  def without(name)
    server(name).halt
    yield
  ensure
    server(name).resume
    wait_for_jetstream
  end

  private

  # A replicated stream can only be placed once a leader is elected and every
  # server has reported to it, so creating one is the proof.
  def wait_for_jetstream
    deadline = Tether::Deadline.after(30)
    Tether.connect(uris) do |client|
      js = client.jetstream(timeout: 2)
      js.create_stream(name: "READY", replicas: SIZE, storage: :memory)
      js.delete_stream("READY")
    end
  rescue Tether::Error
    raise if deadline.expired?

    Thread::Queue.new.pop(timeout: 0.1)
    retry
  end
end
