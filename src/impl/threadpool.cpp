/**
 * Copyright (c) 2020 Paul-Louis Ageneau
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#include "threadpool.hpp"
#include "utils.hpp"

namespace rtc::impl {

ThreadPool &ThreadPool::Instance() {
	static auto *instance = new ThreadPool;
	return *instance;
}

ThreadPool &ThreadPool::Resolver() {
	static auto *instance = new ThreadPool;
	return *instance;
}

bool ThreadPool::enqueueLookup(std::function<void()> task) {
	// getaddrinfo can block indefinitely. Never run it on the transport workers.
	constexpr int workers = 4;
	constexpr size_t maxQueued = 64;
	auto &pool = Resolver();
	std::lock_guard lock(pool.mMutex);
	if (pool.mTasks.size() >= maxQueued)
		return false;

	if (pool.count() == 0)
		pool.spawn(workers);

	pool.mTasks.push({clock::now(), [task = std::move(task)] {
		                  try {
			                  task();
		                  } catch (const std::exception &e) {
			                  PLOG_WARNING << "Remote candidate lookup failed: " << e.what();
		                  }
	                  }});
	pool.mTasksCondition.notify_one();
	return true;
}

ThreadPool::ThreadPool() {}

ThreadPool::~ThreadPool() {}

int ThreadPool::count() const {
	std::unique_lock lock(mWorkersMutex);
	return int(mWorkers.size());
}

void ThreadPool::spawn(int count) {
	std::unique_lock lock(mWorkersMutex);
	while (count-- > 0)
		mWorkers.emplace_back(std::bind(&ThreadPool::run, this));
}

void ThreadPool::join() {
	{
		std::unique_lock lock(mMutex);
		mWaitingCondition.wait(lock, [&]() { return mBusyWorkers == 0; });
		mJoining = true;
		mTasksCondition.notify_all();
	}

	std::unique_lock lock(mWorkersMutex);
	for (auto &w : mWorkers)
		w.join();

	mWorkers.clear();

	mJoining = false;
}

void ThreadPool::clear() {
	std::unique_lock lock(mMutex);
	while (!mTasks.empty())
		mTasks.pop();
}

void ThreadPool::run() {
	utils::this_thread::set_name("RTC worker");
	++mBusyWorkers;
	scope_guard guard([&]() { --mBusyWorkers; });
	while (runOne()) {
	}
}

bool ThreadPool::runOne() {
	if (auto task = dequeue()) {
		task();
		return true;
	}
	return false;
}

std::function<void()> ThreadPool::dequeue() {
	std::unique_lock lock(mMutex);
	while (!mJoining) {
		std::optional<clock::time_point> time;
		if (!mTasks.empty()) {
			time = mTasks.top().time;
			if (*time <= clock::now()) {
				auto func = std::move(mTasks.top().func);
				mTasks.pop();
				return func;
			}
		}

		--mBusyWorkers;
		scope_guard guard([&]() { ++mBusyWorkers; });
		mWaitingCondition.notify_all();
		if (time)
			mTasksCondition.wait_until(lock, *time);
		else
			mTasksCondition.wait(lock);
	}
	return nullptr;
}

} // namespace rtc::impl
