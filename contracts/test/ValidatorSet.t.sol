// SPDX-License-Identifier: MIT OR Apache-2.0
pragma solidity 0.8.28;

import {ValidatorSet} from "../src/ValidatorSet.sol";

interface Vm {
    function prank(address sender) external;
    function store(address target, bytes32 slot, bytes32 value) external;
    function expectRevert(bytes calldata) external;
    function expectRevert(bytes4) external;
    function roll(uint256) external;
}

contract ValidatorSetTest {
    Vm constant vm = Vm(address(uint160(uint256(keccak256("hevm cheat code")))));
    ValidatorSet set;

    function key(uint256 i) internal pure returns (bytes32) {
        return keccak256(abi.encode("key", i));
    }

    function operator(uint256 i) internal pure returns (address) {
        return address(uint160(0x1000 + i));
    }

    function validator(uint256 i, uint64 stake) internal pure returns (ValidatorSet.Validator memory) {
        return ValidatorSet.Validator(key(i), operator(i), stake, address(uint160(0x2000 + i)));
    }

    function one(ValidatorSet.Validator memory v) internal pure returns (ValidatorSet.Validator[] memory list) {
        list = new ValidatorSet.Validator[](1);
        list[0] = v;
    }

    /// Four validators with one stake each, written like the genesis state.
    function setUp() public {
        set = new ValidatorSet();
        genesis(4);
    }

    function genesis(uint256 count) internal {
        uint256 base = uint256(keccak256(abi.encode(uint256(0), uint256(1))));
        vm.store(address(set), bytes32(base + 1), bytes32(count));
        uint256 data = uint256(keccak256(abi.encode(base + 1)));
        for (uint256 i = 0; i < count; i++) {
            ValidatorSet.Validator memory v = validator(i, 1);
            vm.store(address(set), bytes32(data + 3 * i), v.publicKey);
            vm.store(address(set), bytes32(data + 3 * i + 1), bytes32(uint256(v.stake) << 160 | uint160(v.operator)));
            vm.store(address(set), bytes32(data + 3 * i + 2), bytes32(uint256(uint160(v.feeRecipient))));
        }
    }

    function vote(uint256 i, uint256 version, ValidatorSet.Validator[] memory changes) internal {
        vm.prank(operator(i));
        set.approve(version, changes);
    }

    function pass(ValidatorSet.Validator[] memory changes) internal {
        uint256 version = set.version();
        for (uint256 i = 0; i < 3; i++) {
            vote(i, version, changes);
        }
        require(set.version() == version + 1, "did not pass");
    }

    function test_genesis_layout() public view {
        ValidatorSet.Validator[] memory v = set.validators();
        require(v.length == 4 && set.version() == 0);
        require(keccak256(abi.encode(v[2])) == keccak256(abi.encode(validator(2, 1))));
    }

    function test_add_needs_a_quorum() public {
        ValidatorSet.Validator[] memory changes = one(validator(9, 5));
        vote(0, 0, changes);
        vote(1, 0, changes);
        vote(1, 0, changes);
        require(set.version() == 0, "repeated votes must not count");
        vm.roll(77);
        vote(3, 0, changes);
        require(set.version() == 1);
        (uint256 approvedIn, ValidatorSet.Validator[] memory v) = set.validatorsAt(1);
        require(approvedIn == 77 && v.length == 5 && v[4].stake == 5);
        (, v) = set.validatorsAt(0);
        require(v.length == 4, "history changed");
    }

    function test_different_changes_do_not_add_up() public {
        vote(0, 0, one(validator(9, 1)));
        vote(1, 0, one(validator(9, 1)));
        vote(2, 0, one(validator(9, 2)));
        require(set.version() == 0);
    }

    function test_votes_are_weighted_by_stake() public {
        pass(one(validator(0, 10)));
        // 10 of 13 is a quorum, 3 of 13 is not.
        for (uint256 i = 1; i < 4; i++) {
            vote(i, 1, one(validator(9, 1)));
        }
        require(set.version() == 1);
        vote(0, 1, one(validator(8, 1)));
        require(set.version() == 2);
    }

    function test_remove_keeps_order() public {
        pass(one(ValidatorSet.Validator(key(1), address(0), 0, address(0))));
        ValidatorSet.Validator[] memory v = set.validators();
        require(v.length == 3 && v[0].publicKey == key(0) && v[1].publicKey == key(2) && v[2].publicKey == key(3));
        vm.expectRevert(ValidatorSet.NotAnOperator.selector);
        vote(1, 1, one(validator(9, 1)));
    }

    function test_replace_key_at_once() public {
        ValidatorSet.Validator[] memory changes = new ValidatorSet.Validator[](2);
        changes[0] = ValidatorSet.Validator(key(1), address(0), 0, address(0));
        changes[1] = validator(1, 1);
        changes[1].publicKey = key(50);
        pass(changes);
        ValidatorSet.Validator[] memory v = set.validators();
        require(v.length == 4 && v[3].publicKey == key(50) && v[3].operator == operator(1));
    }

    function test_votes_are_void_after_a_change() public {
        vote(0, 0, one(validator(8, 1)));
        vote(1, 0, one(validator(8, 1)));
        pass(one(validator(9, 1)));
        vm.expectRevert(abi.encodeWithSelector(ValidatorSet.VersionChanged.selector, 1));
        vote(2, 0, one(validator(8, 1)));
    }

    function test_revoke() public {
        ValidatorSet.Validator[] memory changes = one(validator(9, 1));
        vote(0, 0, changes);
        vote(1, 0, changes);
        bytes32 id = set.proposalId(0, changes);
        vm.prank(operator(0));
        set.revoke(id);
        vote(2, 0, changes);
        require(set.version() == 0);
        vote(3, 0, changes);
        require(set.version() == 1);
    }

    function test_rejects_unusable_sets() public {
        vm.expectRevert(ValidatorSet.NothingToChange.selector);
        vote(0, 0, new ValidatorSet.Validator[](0));

        vm.expectRevert(abi.encodeWithSelector(ValidatorSet.UnknownValidator.selector, key(9)));
        vote(0, 0, one(validator(9, 0)));

        ValidatorSet.Validator memory v = validator(9, 1);
        v.operator = operator(0);
        vm.expectRevert(abi.encodeWithSelector(ValidatorSet.DuplicateOperator.selector, operator(0)));
        vote(0, 0, one(v));

        v.operator = address(0);
        vm.expectRevert(abi.encodeWithSelector(ValidatorSet.InvalidValidator.selector, key(9)));
        vote(0, 0, one(v));

        vm.expectRevert(ValidatorSet.TooMuchStake.selector);
        vote(0, 0, one(validator(9, type(uint64).max)));

        ValidatorSet.Validator[] memory all = new ValidatorSet.Validator[](4);
        for (uint256 i = 0; i < 4; i++) {
            all[i] = validator(i, 0);
        }
        vm.expectRevert(ValidatorSet.InvalidSetSize.selector);
        vote(0, 0, all);
    }

    function test_strangers_cannot_vote() public {
        vm.expectRevert(ValidatorSet.NotAnOperator.selector);
        vote(9, 0, one(validator(9, 1)));
    }

    /// Has to fit into a transaction, which Osaka limits to 2^24 gas.
    function test_gas_of_the_largest_set() public {
        genesis(99);
        ValidatorSet.Validator[] memory changes = one(validator(200, 1));
        for (uint256 i = 0; i < 66; i++) {
            vote(i, 0, changes);
        }
        uint256 before = gasleft();
        vote(66, 0, changes);
        require(before - gasleft() < 14_000_000, "too expensive");
        require(set.validators().length == 100);
    }
}
