/**
 * Copyright (c) 2026 Kirill Rudnikov
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#include "rtc/rtc.hpp"
#include "test.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <thread>

using namespace rtc;
using namespace std;
using namespace chrono_literals;

namespace {

template <typename Predicate> void waitFor(Predicate ready, const char *failure) {
	const auto deadline = chrono::steady_clock::now() + 10s;
	while (!ready()) {
		if (chrono::steady_clock::now() >= deadline)
			throw runtime_error(failure);
		this_thread::sleep_for(10ms);
	}
}

Description completeDescription(PeerConnection &pc) {
	waitFor([&] { return pc.gatheringState() == PeerConnection::GatheringState::Complete; },
	        "Local gathering timed out");
	auto local = pc.localDescription();
	if (!local || !local->ended() || local->candidates().empty())
		throw runtime_error("Missing candidates in complete description");
	return *local;
}

shared_ptr<atomic<int>> observeCompletions(PeerConnection &pc) {
	auto count = make_shared<atomic<int>>(0);
	pc.onIceStateChange([count](PeerConnection::IceState state) {
		if (state == PeerConnection::IceState::Completed)
			++*count;
	});
	return count;
}

void checkRollback(PeerConnection &pc, int round) {
	auto active = completeDescription(pc);
	LocalDescriptionInit pending;
	pending.iceUfrag = "pending";
	pending.icePwd = "testOnlyAbandoned0123456789";
	pc.setLocalDescription(Description::Type::Offer, pending);
	if (round == 3)
		return; // The competing offer triggers the rollback.

	if (round == 1)
		pc.setLocalDescription(Description::Type::Rollback);
	else
		pc.setRemoteDescription(Description("", Description::Type::Rollback));

	auto restored = completeDescription(pc);
	if (restored.iceUfrag() != active.iceUfrag() || restored.icePwd() != active.icePwd())
		throw runtime_error("Rollback did not restore the active generation");

	// A new offer without a restart reads the credentials back from the transport.
	pc.setLocalDescription(Description::Type::Offer);
	if (completeDescription(pc).iceUfrag() != active.iceUfrag())
		throw runtime_error("ICE transport retained the pending generation");
	pc.setLocalDescription(Description::Type::Rollback);
	completeDescription(pc);
}

void checkRejectedRollback(PeerConnection &pc) {
	const auto state = pc.signalingState();
	const auto ufrag = pc.remoteDescription().value().iceUfrag();
	for (bool local : {true, false}) {
		try {
			if (local)
				pc.setLocalDescription(Description::Type::Rollback);
			else
				pc.setRemoteDescription(Description("", Description::Type::Rollback));
			throw runtime_error("Unexpected rollback success");
		} catch (const logic_error &) {
		}
		if (pc.signalingState() != state || pc.remoteDescription()->iceUfrag() != ufrag)
			throw runtime_error("Rejected rollback changed signaling");
	}
}

void checkEmptyRestart(PeerConnection &pc, Description offer) {
	offer.setIceAttribute("empty", "testOnlyEmpty012345678901");
	offer.extractCandidates();
	offer.endCandidates();
	pc.setRemoteDescription(std::move(offer));
	pc.addRemoteCandidate(Candidate("candidate:late 1 UDP 1234 192.0.2.1 12345 typ host"));
	auto remote = pc.remoteDescription();
	if (!remote || !remote->ended() || !remote->candidates().empty())
		throw runtime_error("Lost end-of-candidates on an empty restart");
}

void signalDescription(PeerConnection &pc, Description description, bool trickle) {
	if (!trickle) {
		pc.setRemoteDescription(std::move(description));
		return;
	}

	auto previous = pc.remoteDescription();
	const auto stale = previous ? previous->iceUfrag().value() : "stale";
	const auto ufrag = description.iceUfrag().value();
	auto candidates = description.extractCandidates();
	pc.setRemoteDescription(std::move(description));

	try {
		pc.finishRemoteCandidates(stale);
		throw runtime_error("Accepted end marker for a stale ICE generation");
	} catch (const invalid_argument &) {
	}

	for (auto &candidate : candidates)
		pc.addRemoteCandidate(std::move(candidate));
	pc.finishRemoteCandidates(ufrag);
	pc.finishRemoteCandidates(ufrag);

	Candidate late("candidate:late 1 UDP 1234 192.0.2.1 12345 typ host");
	pc.addRemoteCandidate(late);
	auto remote = pc.remoteDescription();
	if (!remote || !remote->ended() || remote->candidates().size() != candidates.size() ||
	    remote->hasCandidate(late))
		throw runtime_error("Unexpected candidates after end-of-candidates");
}

TestResult runIceRestart(bool trickle) {
	try {
		Configuration config;
		config.disableAutoNegotiation = true;
		PeerConnection a(config), b(config);
		auto first = observeCompletions(a);
		auto second = observeCompletions(b);
		DataChannelInit init;
		init.negotiated = true;
		init.id = 1;
		auto tx = a.createDataChannel("restart", init);
		auto rx = b.createDataChannel("restart", init);
		auto received = make_shared<atomic<int>>(0);
		rx->onMessage([received](message_variant message) {
			if (holds_alternative<string>(message))
				++*received;
		});

		for (int round = 0; round < 5; ++round) {
			// Reverse the offerer on the final restart, keeping the DTLS association.
			auto &offerer = round == 4 ? b : a;
			auto &answerer = round == 4 ? a : b;
			LocalDescriptionInit offer;
			offer.iceUfrag = "offer" + to_string(round);
			offer.icePwd = "testOnly0123456789012345" + to_string(round);
			offerer.setLocalDescription(Description::Type::Offer, offer);
			auto local = completeDescription(offerer);
			if (local.role() != Description::Role::ActPass)
				throw runtime_error("Expected actpass offer");

			if (round > 0 && round < 4)
				checkRollback(answerer, round);
			if (round == 1)
				local.addCandidate(Candidate("candidate:dns 1 UDP 1234 localhost 54321 typ host"));

			signalDescription(answerer, std::move(local), trickle);
			if (round == 1)
				checkRejectedRollback(answerer);
			if (round && !answerer.remoteDescription()->ended())
				throw runtime_error("Missing remote end-of-candidates");
			answerer.setLocalDescription(Description::Type::Answer);
			auto answer = completeDescription(answerer);
			auto expected = round == 4 ? Description::Role::Active : Description::Role::Passive;
			if (answer.role() != expected)
				throw runtime_error("DTLS role changed on restart");
			if (answer.iceUfrag() == "pending")
				throw runtime_error("Rolled back ICE credentials reused");
			signalDescription(offerer, std::move(answer), trickle);
			if (round == 1)
				checkRejectedRollback(offerer);

			// Traffic on the previous route alone does not prove that ICE restarted.
			waitFor(
			    [&] {
				    return first->load() == round + 1 && second->load() == round + 1 &&
				           a.state() == PeerConnection::State::Connected &&
				           b.state() == PeerConnection::State::Connected && tx->isOpen() &&
				           rx->isOpen();
			    },
			    "ICE did not complete on the original peer connections");
			tx->send("message " + to_string(round));
			waitFor([&] { return received->load() == round + 1; },
			        "DataChannel delivery timed out");
		}
		checkEmptyRestart(a, completeDescription(b));
		return TestResult(true);
	} catch (const exception &e) {
		return TestResult(false, e.what());
	}
}

} // namespace

TestResult test_ice_restart() { return runIceRestart(false); }

TestResult test_trickle_ice_restart() { return runIceRestart(true); }
