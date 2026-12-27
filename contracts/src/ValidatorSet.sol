// SPDX-License-Identifier: MIT OR Apache-2.0
pragma solidity 0.8.28;

/// The validators of the chain. Part of the genesis state.
///
/// Every validator has an operator, an ordinary account that votes on changes. As soon as operators
/// with a quorum of the stake approved the same changes, those apply, and the nodes continue with
/// the new validators after the consensus commit that contains the last vote.
///
/// The nodes read the storage directly (crates/node/src/validators.rs), so its layout must not
/// change.
contract ValidatorSet {
    struct Validator {
        /// Ed25519 consensus key.
        bytes32 publicKey;
        /// Votes on changes. Can be a contract, e.g. a multisig wallet.
        address operator;
        uint64 stake;
        /// Receives the fees of blocks whose commit was led by this validator.
        address feeRecipient;
    }

    struct Set {
        /// Block in which the set was approved.
        uint256 approvedIn;
        Validator[] validators;
    }

    uint256 public constant MAX_VALIDATORS = 100;
    uint256 public constant MAX_TOTAL_STAKE = 2 ** 62;

    /// Number of the current set. The genesis set has number 0.
    uint256 public version;
    mapping(uint256 version => Set) private sets;
    /// Who approved which proposal.
    mapping(bytes32 proposal => mapping(address operator => bool)) public approved;

    event Approved(bytes32 indexed proposal, address indexed operator, uint256 stake, uint256 quorum);
    event Revoked(bytes32 indexed proposal, address indexed operator);
    event Changed(uint256 indexed version);

    error NotAnOperator();
    error VersionChanged(uint256 current);
    error NothingToChange();
    error UnknownValidator(bytes32 publicKey);
    error InvalidValidator(bytes32 publicKey);
    error DuplicateOperator(address operator);
    error InvalidSetSize();
    error TooMuchStake();

    /// Votes for `changes` to the set with number `currentVersion`. A validator in `changes`
    /// replaces the one with the same public key, or is added if there is none. Zero stake removes
    /// it. All changes apply at once, which allows to swap a public key for another one.
    ///
    /// Every operator has to pass exactly the same arguments. Once the set changes for whatever
    /// reason, votes for all other proposals are void.
    function approve(uint256 currentVersion, Validator[] calldata changes) external {
        if (currentVersion != version) revert VersionChanged(version);
        if (!isOperator(msg.sender)) revert NotAnOperator();
        // Already checked with the first vote, so nobody votes for something impossible.
        Validator[] memory next = _apply(changes);

        bytes32 proposal = proposalId(currentVersion, changes);
        approved[proposal][msg.sender] = true;
        (uint256 stake, uint256 quorum) = approval(proposal);
        emit Approved(proposal, msg.sender, stake, quorum);
        if (stake < quorum) return;

        version = currentVersion + 1;
        Set storage set = sets[currentVersion + 1];
        set.approvedIn = block.number;
        for (uint256 i = 0; i < next.length; i++) {
            set.validators.push(next[i]);
        }
        emit Changed(currentVersion + 1);
    }

    /// Withdraws a vote.
    function revoke(bytes32 proposal) external {
        approved[proposal][msg.sender] = false;
        emit Revoked(proposal, msg.sender);
    }

    /// The current validators.
    function validators() external view returns (Validator[] memory) {
        return sets[version].validators;
    }

    function validatorsAt(uint256 number) external view returns (uint256 approvedIn, Validator[] memory) {
        return (sets[number].approvedIn, sets[number].validators);
    }

    function isOperator(address account) public view returns (bool) {
        Validator[] storage current = sets[version].validators;
        for (uint256 i = 0; i < current.length; i++) {
            if (current[i].operator == account) return true;
        }
        return false;
    }

    function proposalId(uint256 currentVersion, Validator[] calldata changes) public pure returns (bytes32) {
        return keccak256(abi.encode(currentVersion, changes));
    }

    /// Stake of the current validators that approved a proposal, and how much it needs.
    function approval(bytes32 proposal) public view returns (uint256 stake, uint256 quorum) {
        Validator[] storage current = sets[version].validators;
        uint256 total = 0;
        for (uint256 i = 0; i < current.length; i++) {
            Validator storage validator = current[i];
            total += validator.stake;
            if (approved[proposal][validator.operator]) stake += validator.stake;
        }
        // Same as in consensus.
        quorum = total * 2 / 3 + 1;
    }

    /// The current set with `changes`. Reverts if the nodes could not use the result.
    function _apply(Validator[] calldata changes) private view returns (Validator[] memory next) {
        if (changes.length == 0) revert NothingToChange();
        Validator[] memory current = sets[version].validators;
        Validator[] memory all = new Validator[](current.length + changes.length);
        uint256 size = current.length;
        for (uint256 i = 0; i < size; i++) {
            all[i] = current[i];
        }

        for (uint256 i = 0; i < changes.length; i++) {
            Validator calldata change = changes[i];
            uint256 position = 0;
            while (position < size && all[position].publicKey != change.publicKey) position++;
            if (change.stake == 0) {
                if (position == size) revert UnknownValidator(change.publicKey);
                // Keeps the order of the others.
                size--;
                for (uint256 j = position; j < size; j++) {
                    all[j] = all[j + 1];
                }
                continue;
            }
            if (change.publicKey == 0 || change.operator == address(0)) {
                revert InvalidValidator(change.publicKey);
            }
            all[position] = change;
            if (position == size) size++;
        }

        if (size == 0 || size > MAX_VALIDATORS) revert InvalidSetSize();
        next = new Validator[](size);
        uint256 total = 0;
        for (uint256 i = 0; i < size; i++) {
            next[i] = all[i];
            total += all[i].stake;
            for (uint256 j = 0; j < i; j++) {
                if (all[j].operator == all[i].operator) revert DuplicateOperator(all[i].operator);
            }
        }
        if (total > MAX_TOTAL_STAKE) revert TooMuchStake();
    }
}
