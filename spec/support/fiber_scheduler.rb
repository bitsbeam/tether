# frozen_string_literal: true

require "io/wait"

# The smallest scheduler that satisfies Fiber::Scheduler: one thread, IO.select
# and a list of sleeping fibers. Every blocking primitive a fiber uses under
# it either suspends that fiber alone or, if it does not cooperate, stalls all
# of them, which is what the specs look for.
class FiberScheduler
  # Runs the block in a fiber of a new scheduled thread and returns its value.
  def self.run(&block)
    Thread.new do
      result = nil
      Fiber.set_scheduler(new)
      Fiber.schedule { result = block.call }
      Fiber.scheduler.run
      result
    end.value
  end

  def initialize
    @readable = {}
    @writable = {}
    @sleeping = {}
    @blocked = {}.compare_by_identity
    @ready = []
    @lock = Thread::Mutex.new
    @wakeup, @signal = IO.pipe
  end

  def run
    step until idle?
  end

  def close
    run
    [@wakeup, @signal].each { |io| io.close unless io.closed? }
  end

  def fiber(&)
    Fiber.new(blocking: false, &).tap(&:resume)
  end

  def io_wait(io, events, timeout)
    fiber = Fiber.current
    @readable[io] = fiber if events.anybits?(IO::READABLE)
    @writable[io] = fiber if events.anybits?(IO::WRITABLE)
    @sleeping[fiber] = now + timeout if timeout
    Fiber.yield
  ensure
    @readable.delete(io) if @readable[io].equal?(fiber)
    @writable.delete(io) if @writable[io].equal?(fiber)
    @sleeping.delete(fiber)
  end

  def kernel_sleep(duration = nil)
    block(:sleep, duration)
    true
  end

  def block(_blocker, timeout = nil)
    fiber = Fiber.current
    @blocked[fiber] = true
    @sleeping[fiber] = now + timeout if timeout
    Fiber.yield
  ensure
    @blocked.delete(fiber)
    @sleeping.delete(fiber)
  end

  def fiber_interrupt(fiber, exception)
    fiber.raise(exception)
  end

  # Called from any thread.
  def unblock(_blocker, fiber)
    @lock.synchronize { @ready << fiber }
    @signal.write_nonblock(".", exception: false)
  end

  private

  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def idle?
    [@readable, @writable, @sleeping, @blocked].all?(&:empty?) && @lock.synchronize { @ready.empty? }
  end

  def step
    readable, writable = IO.select([@wakeup, *@readable.keys], @writable.keys, [], pause)
    @wakeup.read_nonblock(1024, exception: false) if readable&.delete(@wakeup)
    events = Hash.new(0)
    readable&.each { |io| events[@readable[io]] |= IO::READABLE }
    writable&.each { |io| events[@writable[io]] |= IO::WRITABLE }
    events.each { |fiber, mask| fiber.resume(mask) if fiber.alive? }
    resume_unblocked
    resume_expired
  end

  def pause
    return 0 if @lock.synchronize { @ready.any? }

    at = @sleeping.each_value.min
    at && [at - now, 0].max
  end

  def resume_unblocked
    @lock.synchronize { @ready.slice!(0..) }.each { |fiber| fiber.resume(true) if @blocked.key?(fiber) }
  end

  def resume_expired
    due = @sleeping.select { |_, at| at <= now }.keys
    due.each { |fiber| fiber.resume(false) if @sleeping.key?(fiber) }
  end
end
